"""TPL/1, the launcher protocol (DESIGN.md, section 5).

This module is the host side of the wire format: frame encoding, an
incremental decoder for launcher frames that checks each length before
buffering, BIND and HEADER encoding with the same validation the launcher
applies, and a strict RESULT decoder. It does no I/O.

All binary integers are unsigned big-endian. ``tests/vectors/tpl1.json``
holds exact-byte vectors that this module and the Go launcher both check.
"""

from __future__ import annotations

import json
import re
import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Final

VERSION: Final = 1

# Host-to-launcher frame types.
HEADER: Final = 0x01
DATA: Final = 0x02
END: Final = 0x03
CANCEL: Final = 0x04
BIND: Final = 0x05
RESIZE: Final = 0x06

# Launcher-to-host frame types.
HELLO: Final = 0x10
STARTED: Final = 0x11
OUT: Final = 0x12
ERR: Final = 0x13
FILE_DATA: Final = 0x14
CREDIT: Final = 0x15
READY: Final = 0x16
RESULT: Final = 0x1F

FRAME_HEAD_LEN: Final = 5
MAX_DATA: Final = 1 << 20
MAX_HEADER: Final = 8 << 20
MAX_BIND: Final = 4 << 10
MAX_RESULT: Final = 64 << 10
INITIAL_CREDIT: Final = 4 << 20
INSTANCE_LEN: Final = 32
HELLO_LEN: Final = 2 + INSTANCE_LEN

# BIND and HEADER field tags.
TAG_MODE: Final = 0x01
TAG_USER: Final = 0x02
TAG_INSTANCE: Final = 0x03
TAG_NO_NEW_PRIVS: Final = 0x04
TAG_WORKDIR: Final = 0x05
TAG_CWD: Final = 0x06
TAG_PATH: Final = 0x07
TAG_ARGV: Final = 0x08
TAG_ENV: Final = 0x09
TAG_TIMEOUT_MS: Final = 0x0A
TAG_LIMIT: Final = 0x0B
TAG_BUDGET_MS: Final = 0x0C
TAG_WINSIZE: Final = 0x0D

MAX_ARGV: Final = 65_536
MAX_ENV: Final = 4_096
# Durations must fit a signed 64-bit nanosecond count after conversion.
MAX_DURATION_MS: Final = (2**63 - 1) // 1_000_000
# LIMIT + 1 must fit a signed 64-bit size.
MAX_LIMIT: Final = 2**63 - 2
# The longest USER that fits in BIND beside the required fields.
MAX_USER: Final = MAX_BIND - 2 - 4 * FRAME_HEAD_LEN - 1 - INSTANCE_LEN - 1

_FRAME_HEAD = struct.Struct(">BI")
_U16 = struct.Struct(">H")
_U32 = struct.Struct(">I")
_U64 = struct.Struct(">Q")
_INT64_MIN: Final = -(2**63)
_INT64_MAX: Final = 2**63 - 1
_U32_MAX: Final = 2**32 - 1


class Mode(IntEnum):
    """BIND MODE values."""

    EXEC = 1
    READ = 2
    WRITE = 3
    PROBE = 4
    CONNECT = 5

    @property
    def op(self) -> str:
        """The RESULT ``op`` name."""
        return self.name.lower()


OPS: Final = frozenset(m.op for m in Mode)
STATUSES: Final = frozenset({"ok", "exited", "signaled", "timeout", "cancelled", "error"})
EFFECTS: Final = frozenset({"none", "possible"})
KINDS: Final = frozenset(
    {
        "badheader",
        "protocol",
        "instance_mismatch",
        "usernotsupported",
        "cwd",
        "notfound",
        "noexec",
        "exec",
        "file",
        "isdir",
        "toolarge",
        "deadline",
        "launch_unknown",
        "internal",
    }
)


class ProtocolError(Exception):
    """Bytes from the launcher violate TPL/1."""


# --- frames -----------------------------------------------------------------

# Payload bounds of each launcher-to-host frame type.
LAUNCHER_LIMITS: Final[dict[int, tuple[int, int]]] = {
    HELLO: (HELLO_LEN, HELLO_LEN),
    STARTED: (4, 4),
    CREDIT: (4, 4),
    OUT: (1, MAX_DATA),
    ERR: (1, MAX_DATA),
    FILE_DATA: (1, MAX_DATA),
    READY: (0, 0),
    RESULT: (1, MAX_RESULT),
}

# Payload bounds of each host-to-launcher frame type.
HOST_LIMITS: Final[dict[int, tuple[int, int]]] = {
    HEADER: (0, MAX_HEADER),
    DATA: (1, MAX_DATA),
    END: (0, 0),
    CANCEL: (0, 0),
    BIND: (0, MAX_BIND),
    RESIZE: (4, 4),
}


@dataclass(frozen=True, slots=True)
class Frame:
    """One decoded frame."""

    type: int
    payload: bytes


def encode_frame(frame_type: int, payload: bytes = b"") -> bytes:
    """Encode one host-to-launcher frame, checking its length bounds."""
    bounds = HOST_LIMITS.get(frame_type)
    if bounds is None:
        raise ValueError(f"0x{frame_type:02x} is not a host frame type")
    if not bounds[0] <= len(payload) <= bounds[1]:
        raise ValueError(f"frame 0x{frame_type:02x} cannot carry {len(payload)} bytes")
    return _FRAME_HEAD.pack(frame_type, len(payload)) + payload


class FrameDecoder:
    """Incremental decoder for launcher-to-host frames.

    A frame's type and length are checked as soon as its five header bytes
    arrive, before any of its payload is buffered, however the bytes are
    split. After an error the decoder holds nothing and rejects every later
    call.
    """

    def __init__(self) -> None:
        self._head = bytearray()
        self._type = 0
        self._size: int | None = None
        self._payload = bytearray()
        self._error: str | None = None

    def feed(self, data: bytes) -> list[Frame]:
        """Add bytes and return every frame they complete."""
        if self._error is not None:
            raise ProtocolError(self._error)
        frames: list[Frame] = []
        view = memoryview(data)
        try:
            while view:
                if self._size is None:
                    take = FRAME_HEAD_LEN - len(self._head)
                    self._head += view[:take]
                    view = view[take:]
                    if len(self._head) < FRAME_HEAD_LEN:
                        break
                    frame_type, size = _FRAME_HEAD.unpack(self._head)
                    bounds = LAUNCHER_LIMITS.get(frame_type)
                    if bounds is None:
                        raise ProtocolError(f"unknown frame type 0x{frame_type:02x}")
                    if not bounds[0] <= size <= bounds[1]:
                        raise ProtocolError(f"frame 0x{frame_type:02x} has length {size}")
                    self._type, self._size = frame_type, size
                take = self._size - len(self._payload)
                self._payload += view[:take]
                view = view[take:]
                if len(self._payload) < self._size:
                    break
                frames.append(Frame(self._type, bytes(self._payload)))
                self._head.clear()
                self._payload = bytearray()
                self._size = None
        except ProtocolError as exc:
            self._error = str(exc)
            self._head.clear()
            self._payload = bytearray()
            self._size = None
            raise
        return frames

    @property
    def pending(self) -> int:
        """Bytes of an incomplete frame."""
        return len(self._head) + len(self._payload)

    def finish(self) -> None:
        """Check that the stream ended at a frame boundary."""
        if self._error is not None:
            raise ProtocolError(self._error)
        if self.pending:
            raise ProtocolError("stream ended inside a frame")


def parse_hello(payload: bytes) -> bytes:
    """Return the instance from a HELLO payload."""
    if len(payload) != HELLO_LEN:
        raise ProtocolError(f"HELLO has {len(payload)} bytes")
    (version,) = _U16.unpack_from(payload)
    if version != VERSION:
        raise ProtocolError(f"launcher speaks TPL/{version}")
    return payload[2:]


def parse_u32(payload: bytes, what: str) -> int:
    """Decode a STARTED or CREDIT payload, which must be positive."""
    if len(payload) != 4:
        raise ProtocolError(f"{what} has {len(payload)} bytes")
    value: int = _U32.unpack(payload)[0]
    if value == 0:
        raise ProtocolError(f"{what} is zero")
    return value


def encode_winsize(cols: int, rows: int) -> bytes:
    """Encode a RESIZE payload or WINSIZE value."""
    if not (0 < cols <= 0xFFFF and 0 < rows <= 0xFFFF):
        raise ValueError(f"window size {cols}x{rows}")
    return _U16.pack(cols) + _U16.pack(rows)


# --- BIND and HEADER ----------------------------------------------------------


def _field(tag: int, value: bytes) -> bytes:
    return _FRAME_HEAD.pack(tag, len(value)) + value


def _check_bytes(name: str, value: bytes, *, nonempty: bool = True) -> None:
    if nonempty and not value:
        raise ValueError(f"{name} is empty")
    if b"\0" in value:
        raise ValueError(f"{name} contains a NUL byte")


def encode_bind(mode: Mode, instance: bytes, *, user: bytes | None, no_new_privs: bool) -> bytes:
    """Encode a BIND payload. ``user=None`` inherits the launcher's identity."""
    if len(instance) != INSTANCE_LEN:
        raise ValueError("instance must be 32 bytes")
    out = [_U16.pack(VERSION), _field(TAG_MODE, bytes([Mode(mode)]))]
    if user is not None:
        _check_bytes("user", user)
        if len(user) > MAX_USER:
            raise ValueError(f"user is {len(user)} bytes, above {MAX_USER}")
        out.append(_field(TAG_USER, user))
    out.append(_field(TAG_INSTANCE, instance))
    out.append(_field(TAG_NO_NEW_PRIVS, b"\x01" if no_new_privs else b"\x00"))
    return b"".join(out)


def _u64_field(tag: int, name: str, value: int, *, low: int, high: int) -> bytes:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} {value!r} is outside {low}..{high}")
    return _field(tag, _U64.pack(value))


def encode_header(
    mode: Mode,
    *,
    workdir: bytes,
    budget_ms: int,
    argv: list[bytes] | None = None,
    env: list[bytes] | None = None,
    cwd: bytes | None = None,
    timeout_ms: int | None = None,
    path: bytes | None = None,
    limit: int | None = None,
    winsize: tuple[int, int] | None = None,
) -> bytes:
    """Encode a HEADER payload, enforcing the launcher's per-mode rules.

    Fields go in tag order, the canonical order of the shared vectors.
    """
    mode = Mode(mode)
    takes_argv = mode in (Mode.EXEC, Mode.CONNECT)
    takes_path = mode in (Mode.READ, Mode.WRITE)
    for field_name, given, allowed in (
        ("argv", argv is not None, takes_argv),
        ("env", env is not None, takes_argv),
        ("cwd", cwd is not None, mode is Mode.EXEC),
        ("timeout_ms", timeout_ms is not None, mode is Mode.EXEC),
        ("path", path is not None, takes_path),
        ("limit", limit is not None, mode is Mode.READ),
        ("winsize", winsize is not None, mode is Mode.CONNECT),
    ):
        if given and not allowed:
            raise ValueError(f"{field_name} is not allowed for {mode.op}")

    budget = _u64_field(TAG_BUDGET_MS, "budget_ms", budget_ms, low=1, high=MAX_DURATION_MS)
    _check_bytes("workdir", workdir)
    if not workdir.startswith(b"/"):
        raise ValueError("workdir must be absolute")
    out = [_U16.pack(VERSION), _field(TAG_WORKDIR, workdir)]
    if cwd is not None:
        _check_bytes("cwd", cwd)
        out.append(_field(TAG_CWD, cwd))
    if takes_path:
        if path is None:
            raise ValueError("path is required")
        _check_bytes("path", path)
        out.append(_field(TAG_PATH, path))
    if takes_argv:
        if not argv:
            raise ValueError("argv is empty")
        if len(argv) > MAX_ARGV:
            raise ValueError(f"more than {MAX_ARGV} arguments")
        _check_bytes("program name", argv[0])
        if mode is Mode.CONNECT and not argv[0].startswith(b"/"):
            raise ValueError("the connect program must be an absolute path")
        for arg in argv:
            _check_bytes("argument", arg, nonempty=False)
            out.append(_field(TAG_ARGV, arg))
        entries = env or []
        if len(entries) > MAX_ENV:
            raise ValueError(f"more than {MAX_ENV} environment entries")
        names: set[bytes] = set()
        for entry in entries:
            name, eq, _ = entry.partition(b"=")
            if not eq or not name or b"\0" in entry:
                raise ValueError(f"bad environment entry {entry!r}")
            if name in names:
                raise ValueError(f"duplicate environment name {name!r}")
            names.add(name)
            out.append(_field(TAG_ENV, entry))
    if timeout_ms is not None:
        out.append(_u64_field(TAG_TIMEOUT_MS, "timeout_ms", timeout_ms, low=1, high=budget_ms - 1))
    if mode is Mode.READ:
        if limit is None:
            raise ValueError("limit is required")
        out.append(_u64_field(TAG_LIMIT, "limit", limit, low=0, high=MAX_LIMIT))
    out.append(budget)
    if mode is Mode.CONNECT:
        if winsize is None:
            raise ValueError("winsize is required")
        out.append(_field(TAG_WINSIZE, encode_winsize(*winsize)))
    payload = b"".join(out)
    if len(payload) > MAX_HEADER:
        raise ValueError(f"HEADER would be {len(payload)} bytes, above {MAX_HEADER}")
    return payload


# --- RESULT -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ErrorInfo:
    """RESULT ``error``."""

    kind: str
    errno: int | None
    syscall: str | None


@dataclass(frozen=True, slots=True)
class Cleanup:
    """RESULT ``cleanup``: the containment outcome."""

    verified: bool
    survivors: int | None


@dataclass(frozen=True, slots=True)
class Probe:
    """RESULT ``probe``: the identity stage 1 verified."""

    uid: int
    gid: int
    groups: tuple[int, ...]
    no_new_privs: bool
    arch: str
    release: str


@dataclass(frozen=True, slots=True)
class Result:
    """A validated RESULT."""

    op: str | None
    status: str
    exit_code: int | None
    signal: int | None
    effects: str
    error: ErrorInfo | None
    cleanup: Cleanup | None
    probe: Probe | None


_RESULT_KEYS: Final = (
    "v",
    "op",
    "status",
    "exit_code",
    "signal",
    "effects",
    "error",
    "cleanup",
    "probe",
)
_ERROR_KEYS: Final = ("kind", "errno", "syscall")
_CLEANUP_KEYS: Final = ("verified", "survivors")
_PROBE_KEYS: Final = ("uid", "gid", "groups", "no_new_privs", "arch", "release")
_STATUS_OPS: Final = {
    "ok": ("read", "write", "probe"),
    "exited": ("exec", "connect"),
    "signaled": ("exec", "connect"),
    "timeout": ("exec", "read", "write"),
}


def _no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ProtocolError(f"duplicate RESULT key {key!r}")
        out[key] = value
    return out


def _reject_constant(name: str) -> Any:
    raise ProtocolError(f"RESULT contains {name}")


def _parse_int(text: str) -> int:
    # Go's unsigned decoding rejects -0, so both sides reject it everywhere.
    if text == "-0":
        raise ProtocolError("RESULT contains -0")
    return int(text)


def _object(value: Any, keys: tuple[str, ...], what: str) -> dict[str, Any]:
    if not isinstance(value, dict) or sorted(value) != sorted(keys):
        raise ProtocolError(f"{what} must be an object with exactly the keys {', '.join(keys)}")
    return value


def _int(value: Any, what: str, low: int = _INT64_MIN, high: int = _INT64_MAX) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ProtocolError(f"{what} {value!r} must be an integer in {low}..{high}")
    return value


def _opt_int(value: Any, what: str, low: int = _INT64_MIN, high: int = _INT64_MAX) -> int | None:
    return None if value is None else _int(value, what, low, high)


def _token(value: Any, allowed: frozenset[str] | tuple[str, ...], what: str) -> str:
    if not isinstance(value, str) or value not in allowed:
        raise ProtocolError(f"{what} {value!r}")
    return value


def _ascii_name(value: str) -> bool:
    return value != "" and all("a" <= c <= "z" or "0" <= c <= "9" or c == "_" for c in value)


#: JSON decoding pairs escaped surrogates; any left over are unpaired.
#: Go's decoder turns them into U+FFFD, so this one does too (5.4).
_SURROGATE: Final = re.compile("[\ud800-\udfff]")


def decode_result(payload: bytes) -> Result:
    """Parse and validate a RESULT payload strictly (section 5.4).

    Exactly the specified keys, no duplicates, no null for a non-nullable
    field, JSON integers only where integers are expected, and the
    cross-field rules the launcher's own encoder enforces.
    """
    try:
        doc = json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=_no_duplicates,
            parse_constant=_reject_constant,
            parse_int=_parse_int,
        )
    except ProtocolError:
        raise
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise ProtocolError(f"RESULT is not UTF-8 JSON: {exc}") from None
    doc = _object(doc, _RESULT_KEYS, "RESULT")

    if _int(doc["v"], "v") != VERSION:
        raise ProtocolError(f"RESULT version {doc['v']}")
    op = None if doc["op"] is None else _token(doc["op"], OPS, "op")
    status = _token(doc["status"], STATUSES, "status")
    effects = _token(doc["effects"], EFFECTS, "effects")
    if op == "probe" and effects != "none":
        raise ProtocolError("a probe reported possible effects")

    exit_code = _opt_int(doc["exit_code"], "exit_code", 0, 255)
    if (status == "exited") != (exit_code is not None):
        raise ProtocolError(f"exit_code {exit_code!r} with status {status!r}")
    signal = _opt_int(doc["signal"], "signal", 1, 64)
    if (status == "signaled") != (signal is not None):
        raise ProtocolError(f"signal {signal!r} with status {status!r}")

    error = None
    if doc["error"] is not None:
        e = _object(doc["error"], _ERROR_KEYS, "error")
        syscall = e["syscall"]
        if syscall is not None and not (isinstance(syscall, str) and _ascii_name(syscall)):
            raise ProtocolError(f"syscall {syscall!r}")
        error = ErrorInfo(
            kind=_token(e["kind"], KINDS, "error kind"),
            errno=_opt_int(e["errno"], "errno", 1),
            syscall=syscall,
        )
    if (status == "error") != (error is not None):
        raise ProtocolError(f"error object with status {status!r}")

    cleanup = None
    if doc["cleanup"] is not None:
        c = _object(doc["cleanup"], _CLEANUP_KEYS, "cleanup")
        if not isinstance(c["verified"], bool):
            raise ProtocolError("cleanup.verified must be a boolean")
        survivors = _opt_int(c["survivors"], "survivors", 0)
        if c["verified"] and survivors != 0:
            raise ProtocolError("verified cleanup must report zero survivors")
        cleanup = Cleanup(verified=c["verified"], survivors=survivors)
    if status in ("timeout", "cancelled") and cleanup is None:
        raise ProtocolError(f"status {status!r} without cleanup")

    ops = _STATUS_OPS.get(status)
    if ops is not None and op not in ops:
        raise ProtocolError(f"status {status!r} for op {op!r}")

    probe = None
    if doc["probe"] is not None:
        p = _object(doc["probe"], _PROBE_KEYS, "probe")
        groups = p["groups"]
        if not isinstance(groups, list):
            raise ProtocolError("probe.groups must be an array")
        group_ids = tuple(_int(g, "probe group", 0, _U32_MAX) for g in groups)
        if list(group_ids) != sorted(set(group_ids)):
            raise ProtocolError("probe.groups must be sorted and unique")
        gid = _int(p["gid"], "probe.gid", 0, _U32_MAX)
        if gid not in group_ids:
            # The effective group set always holds the effective GID (5.4).
            raise ProtocolError("probe.groups must include probe.gid")
        if not isinstance(p["no_new_privs"], bool):
            raise ProtocolError("probe.no_new_privs must be a boolean")
        if not isinstance(p["release"], str):
            raise ProtocolError("probe.release must be a string")
        probe = Probe(
            uid=_int(p["uid"], "probe.uid", 0, _U32_MAX),
            gid=gid,
            groups=group_ids,
            no_new_privs=p["no_new_privs"],
            arch=_token(p["arch"], ("amd64", "arm64"), "probe.arch"),
            release=_SURROGATE.sub("\ufffd", p["release"]),
        )
    if (probe is not None) != (op == "probe" and status == "ok"):
        raise ProtocolError(f"probe object with op {op!r} and status {status!r}")

    return Result(
        op=op,
        status=status,
        exit_code=exit_code,
        signal=signal,
        effects=effects,
        error=error,
        cleanup=cleanup,
        probe=probe,
    )
