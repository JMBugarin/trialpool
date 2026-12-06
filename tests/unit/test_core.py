"""Session-core tests against a scripted launcher (DESIGN.md, 5, 7, 8, 13).

Each test scripts the launcher side of TPL/1 frame by frame, so every
failure path the real launcher should never take can be exercised too.
"""

from __future__ import annotations

import asyncio
import errno
import json
import math
import struct
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from typing import Any

import anyio
import pytest
from inspect_ai.util import (
    OutputLimitExceededError,
    SandboxTimeoutError,
    SandboxUserUnsupportedError,
)
from inspect_ai.util._sandbox.limits import override_max_exec_output_size

from trialpool import core as core_mod
from trialpool import protocol as p
from trialpool.core import CoreSettings, SandboxCore
from trialpool.errors import ConfigurationError, TransportError
from trialpool.transport.base import (
    BindingError,
    LauncherProcess,
    Transport,
    TransportStartError,
)
from trialpool.transport.bound import BoundTransport

INSTANCE = bytes(range(32))
OTHER = bytes(range(1, 33))
VERIFIED = {"verified": True, "survivors": 0}
BIND_FRAGMENT = p.MAX_BIND + p.FRAME_HEAD_LEN


class HostEOF(Exception):
    def __init__(self, partial: bool) -> None:
        super().__init__("host closed input" + (" inside a frame" if partial else ""))
        self.partial = partial


def parse_tlv(payload: bytes) -> dict[int, list[bytes]]:
    assert payload[:2] == b"\x00\x01"
    out: dict[int, list[bytes]] = {}
    i = 2
    while i < len(payload):
        tag, n = struct.unpack_from(">BI", payload, i)
        out.setdefault(tag, []).append(payload[i + 5 : i + 5 + n])
        i += 5 + n
    assert i == len(payload)
    return out


def u64(v: bytes) -> int:
    return int(struct.unpack(">Q", v)[0])


def doc(op: str | None, status: str, **kw: Any) -> dict[str, Any]:
    d: dict[str, Any] = {
        "v": 1,
        "op": op,
        "status": status,
        "exit_code": None,
        "signal": None,
        "effects": "possible",
        "error": None,
        "cleanup": None,
        "probe": None,
    }
    d.update(kw)
    return d


def err(kind: str, code: int | None = None, syscall: str | None = None) -> dict[str, Any]:
    return {"kind": kind, "errno": code, "syscall": syscall}


class Launcher:
    """The launcher end of one session."""

    def __init__(self) -> None:
        self.h2l_send, self.h2l_recv = anyio.create_memory_object_stream[bytes](math.inf)
        self.l2h_send, self.l2h_recv = anyio.create_memory_object_stream[bytes](math.inf)
        self.buf = bytearray()
        self.exited = anyio.Event()
        self.status: int | None = 0
        self.frames: list[tuple[int, bytes]] = []
        self.host_eof = False

    async def frame(self) -> tuple[int, bytes]:
        while True:
            if len(self.buf) >= 5:
                t, n = struct.unpack_from(">BI", self.buf)
                if len(self.buf) >= 5 + n:
                    payload = bytes(self.buf[5 : 5 + n])
                    del self.buf[: 5 + n]
                    self.frames.append((t, payload))
                    return t, payload
            try:
                self.buf += await self.h2l_recv.receive()
            except (anyio.EndOfStream, anyio.ClosedResourceError):
                self.host_eof = True
                raise HostEOF(bool(self.buf)) from None

    async def expect(self, frame_type: int) -> bytes:
        t, payload = await self.frame()
        assert t == frame_type, f"expected 0x{frame_type:02x}, got 0x{t:02x}"
        return payload

    async def send(self, frame_type: int, payload: bytes = b"") -> None:
        await self.raw(struct.pack(">BI", frame_type, len(payload)) + payload)

    async def raw(self, data: bytes) -> None:
        try:
            await self.l2h_send.send(data)
        except (anyio.BrokenResourceError, anyio.ClosedResourceError):
            self.host_eof = True
            raise HostEOF(False) from None

    async def hello(self, instance: bytes = INSTANCE) -> None:
        await self.send(p.HELLO, b"\x00\x01" + instance)

    async def bind(self) -> dict[int, list[bytes]]:
        fields = parse_tlv(await self.expect(p.BIND))
        await self.send(p.READY)
        return fields

    async def result(self, d: dict[str, Any], status: int | None = 0) -> None:
        await self.send(p.RESULT, json.dumps(d).encode())
        await self.finish(status)

    async def finish(self, status: int | None = 0) -> None:
        await self.l2h_send.aclose()
        self.status = status
        self.exited.set()

    def crash(self) -> None:
        """End the session the way a dead launcher would."""
        self.l2h_send.close()
        self.status = None
        self.exited.set()

    async def start_io(self, credit: int = p.INITIAL_CREDIT) -> None:
        await self.send(p.STARTED, struct.pack(">I", 4242))
        await self.send(p.CREDIT, struct.pack(">I", credit))

    async def read_input(self, regrant: bool = True) -> bytes:
        data = bytearray()
        while True:
            t, payload = await self.frame()
            if t == p.END:
                return bytes(data)
            assert t == p.DATA, hex(t)
            data += payload
            if regrant:
                await self.send(p.CREDIT, struct.pack(">I", len(payload)))


Script = Callable[[Launcher], Awaitable[None]]
REFUSE = object()


class FakeProcess(LauncherProcess):
    def __init__(self, side: Launcher, on_send: Callable[[bytes], Awaitable[None]] | None) -> None:
        self.side = side
        self.on_send = on_send
        self.aborted = False

    async def send(self, data: bytes) -> None:
        if self.on_send is not None:
            await self.on_send(data)
        await self.side.h2l_send.send(data)

    async def close_input(self) -> None:
        await self.side.h2l_send.aclose()

    async def receive(self) -> bytes:
        try:
            return await self.side.l2h_recv.receive()
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            return b""

    async def receive_stderr(self) -> bytes:
        return b""

    async def wait(self) -> int | None:
        await self.side.exited.wait()
        return self.side.status

    async def abort(self) -> None:
        self.aborted = True
        self.side.h2l_send.close()
        self.side.l2h_recv.close()


class Spawner:
    """Runs launcher scripts as plain asyncio tasks.

    An anyio task group cannot span a pytest-asyncio fixture's setup and
    teardown, which run in different tasks.
    """

    def __init__(self) -> None:
        self.tasks: list[asyncio.Task[None]] = []

    def start_soon(self, fn: Callable[[], Coroutine[Any, Any, None]]) -> None:
        self.tasks.append(asyncio.get_running_loop().create_task(fn()))

    async def close(self) -> None:
        for task in self.tasks:
            task.cancel()
        results = await asyncio.gather(*self.tasks, return_exceptions=True)
        failures = [r for r in results if isinstance(r, BaseException)]
        failures = [r for r in failures if not isinstance(r, asyncio.CancelledError)]
        if failures:
            raise failures[0]


class FakeTransport(Transport):
    def __init__(
        self,
        tg: Spawner,
        *scripts: Script | object,
        on_send: Callable[[bytes], Awaitable[None]] | None = None,
    ) -> None:
        self.tg = tg
        self.scripts = list(scripts)
        self.sides: list[Launcher] = []
        self.processes: list[FakeProcess] = []
        self.on_send = on_send

    @property
    def sessions(self) -> int:
        return len(self.sides) + sum(1 for s in self.scripts[: self._started] if s is REFUSE)

    _started = 0

    async def start(self) -> LauncherProcess:
        script = self.scripts[min(self._started, len(self.scripts) - 1)]
        self._started += 1
        if script is REFUSE:
            raise TransportStartError("refused")
        if isinstance(script, BaseException):
            raise script
        side = Launcher()
        self.sides.append(side)

        async def run() -> None:
            try:
                await script(side)  # type: ignore[operator]
            except HostEOF:
                pass
            except BaseException:
                side.crash()
                raise

        self.tg.start_soon(run)
        proc = FakeProcess(side, self.on_send)
        self.processes.append(proc)
        return proc


@pytest.fixture
async def tg() -> AsyncIterator[Spawner]:
    spawner = Spawner()
    yield spawner
    await spawner.close()


@pytest.fixture
def fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core_mod, "RESERVE_S", 0.5)
    monkeypatch.setattr(core_mod, "ACK_S", 0.3)
    monkeypatch.setattr(core_mod, "RETRY_BACKOFF_S", (0.01, 0.01))


def make_core(
    transport: Transport,
    *,
    lifetime: float = 3600,
    instance: bytes | None = INSTANCE,
    no_new_privs: bool = True,
    connect_timeout: float = 2,
    before_header: Callable[[], Awaitable[None]] | None = None,
) -> SandboxCore:
    fences: list[tuple[str, str]] = []

    async def on_fence(kind: str, reason: str) -> None:
        fences.append((kind, reason))

    c = SandboxCore(
        transport,
        CoreSettings(
            workdir="/w",
            connect_timeout_s=connect_timeout,
            file_timeout_s=300,
            no_new_privs=no_new_privs,
        ),
        lifetime_deadline=time.monotonic() + lifetime,
        limiter=anyio.Semaphore(8),
        instance=instance,
        before_header=before_header,
        on_fence=on_fence,
    )
    c.fences = fences  # type: ignore[attr-defined]
    return c


def exec_script(
    out: bytes = b"",
    errb: bytes = b"",
    code: int = 0,
    *,
    want_input: bytes | None = b"",
    checks: Callable[[dict[int, list[bytes]], dict[int, list[bytes]]], None] | None = None,
) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        bind = await side.bind()
        header = parse_tlv(await side.expect(p.HEADER))
        if checks is not None:
            checks(bind, header)
        await side.start_io()
        data = await side.read_input()
        if want_input is not None:
            assert data == want_input
        if out:
            await side.send(p.OUT, out)
        if errb:
            await side.send(p.ERR, errb)
        await side.result(doc("exec", "exited", exit_code=code, cleanup=VERIFIED))

    return script


# --- happy paths ----------------------------------------------------------------


async def test_exec_round_trip_and_wire_fields(tg: Spawner) -> None:
    def checks(bind: dict[int, list[bytes]], header: dict[int, list[bytes]]) -> None:
        assert bind[p.TAG_MODE] == [b"\x01"]
        assert bind[p.TAG_USER] == [b"nonroot"]
        assert bind[p.TAG_INSTANCE] == [INSTANCE]
        assert bind[p.TAG_NO_NEW_PRIVS] == [b"\x01"]
        assert header[p.TAG_WORKDIR] == [b"/w"]
        assert header[p.TAG_ARGV] == [b"sh", b"-c", b"caf\xc3\xa9 \xff"]
        assert sorted(header[p.TAG_ENV]) == [b"A=1", b"B="]
        assert header[p.TAG_CWD] == [b"sub"]
        assert u64(header[p.TAG_TIMEOUT_MS][0]) == 1501
        budget = u64(header[p.TAG_BUDGET_MS][0])
        assert 3_500_000 < budget < 3_600_000 - 20_000

    transport = FakeTransport(
        tg, exec_script(b"hi\n", b"warn\n", 3, want_input=b"in", checks=checks)
    )
    c = make_core(transport)
    r = await c.exec(
        ["sh", "-c", "café \udcff"],
        input="in",
        cwd="sub",
        env={"A": "1", "B": ""},
        user="nonroot",
        timeout=1.5004,
    )
    assert (r.success, r.returncode, r.stdout, r.stderr) == (False, 3, "hi\n", "warn\n")
    assert transport.processes[0].aborted
    assert c.fenced is None


async def test_large_input_respects_the_credit_window(tg: Spawner) -> None:
    payload = bytes(range(256)) * (3 * 4096 + 7)

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io(credit=1000)
        data = bytearray()
        outstanding = 1000
        while True:
            t, chunk = await side.frame()
            if t == p.END:
                break
            assert t == p.DATA
            assert len(chunk) <= outstanding
            outstanding -= len(chunk)
            data += chunk
            if outstanding == 0:
                outstanding = 777
                await side.send(p.CREDIT, struct.pack(">I", 777))
        assert data == payload
        await side.result(doc("exec", "exited", exit_code=0, cleanup=VERIFIED))

    r = await make_core(FakeTransport(tg, script)).exec(["cat"], input=payload)
    assert r.success


@pytest.mark.parametrize("max_fragment", [BIND_FRAGMENT, 2 * core_mod.DATA_CHUNK])
async def test_exec_writes_respect_fragment_limits(
    tg: Spawner, fast: None, max_fragment: int
) -> None:
    fragment_size = min(max_fragment, core_mod.DATA_CHUNK + p.FRAME_HEAD_LEN)
    data_size = fragment_size - p.FRAME_HEAD_LEN
    payload = b"x" * (2 * data_size + 1)

    async def check_size(fragment: bytes) -> None:
        assert len(fragment) <= fragment_size

    transport = FakeTransport(tg, exec_script(want_input=payload), on_send=check_size)
    transport.max_fragment = max_fragment
    result = await make_core(transport).exec(
        ["cat", "a" * fragment_size], input=payload, user="u" * p.MAX_USER
    )

    assert result.success
    frames = transport.sides[0].frames
    assert len(frames[0][1]) == p.MAX_BIND
    assert [len(data) for kind, data in frames if kind == p.DATA] == [data_size, data_size, 1]


def test_transport_fragment_must_fit_bind(tg: Spawner) -> None:
    transport = FakeTransport(tg, REFUSE)
    transport.max_fragment = BIND_FRAGMENT - 1
    with pytest.raises(ConfigurationError, match="max_fragment"):
        make_core(transport)
    assert transport.sessions == 0


async def test_output_keeps_the_last_bytes(tg: Spawner) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        for i in range(10):
            await side.send(p.OUT, str(i).encode() * 100)
        await side.send(p.ERR, b"\xff")
        await side.result(doc("exec", "exited", exit_code=0, cleanup=VERIFIED))

    with override_max_exec_output_size(150):
        r = await make_core(FakeTransport(tg, script)).exec(["x"])
    assert r.stdout == "8" * 50 + "9" * 100
    assert r.stderr == "�"


async def test_signaled_and_ordinary_exit_codes(tg: Spawner) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await side.result(doc("exec", "signaled", signal=15, cleanup=VERIFIED))

    r = await make_core(FakeTransport(tg, script)).exec(["x"], timeout=30)
    assert (r.success, r.returncode) == (False, 143)


async def test_first_probe_records_the_instance(tg: Spawner) -> None:
    probe = {
        "uid": 1111,
        "gid": 1111,
        "groups": [1111],
        "no_new_privs": True,
        "arch": "arm64",
        "release": "6.8",
    }

    async def script(side: Launcher) -> None:
        await side.hello(OTHER)
        bind = await side.bind()
        assert bind[p.TAG_INSTANCE] == [OTHER]
        header = parse_tlv(await side.expect(p.HEADER))
        assert set(header) == {p.TAG_WORKDIR, p.TAG_BUDGET_MS}
        await side.result(doc("probe", "ok", effects="none", probe=probe))

    c = make_core(FakeTransport(tg, script), instance=None)
    with pytest.raises(TransportError) as info:
        await c.probe("nonroot")
    assert info.value.kind == "unbound"
    report = await c.probe("nonroot", first=True)
    assert report.instance == OTHER
    assert report.probe.uid == 1111


# --- Inspect mapping --------------------------------------------------------------


def error_script(op: str, error: dict[str, Any], *, started: bool = False) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        if started:
            await side.start_io()
        await side.result(doc(op, "error", effects="none", error=error))

    return script


@pytest.mark.parametrize(
    ("error", "code", "fragment"),
    [
        (err("notfound", 2), 127, "nope: command not found"),
        (err("cwd", 2, "chdir"), 127, "/w/missing"),
        (err("cwd", 20, "chdir"), 127, "/w/missing"),
        (err("cwd", 5, "chdir"), 126, "Input/output error"),
        (err("exec", 8, "execve"), 126, "Exec format error"),
        (err("exec", 7, "execve"), 126, "Argument list too long"),
    ],
)
async def test_exec_launch_failures_are_results(
    tg: Spawner, error: dict[str, Any], code: int, fragment: str
) -> None:
    r = await make_core(FakeTransport(tg, error_script("exec", error))).exec(
        ["nope"], cwd="/w/missing"
    )
    assert (r.success, r.returncode, r.stdout) == (False, code, "")
    assert fragment in r.stderr


@pytest.mark.parametrize(
    ("error", "exc"),
    [
        (err("noexec", 13, "execve"), PermissionError),
        (err("cwd", 13, "chdir"), PermissionError),
        (err("cwd", 1, "chdir"), PermissionError),
        (err("usernotsupported"), SandboxUserUnsupportedError),
    ],
)
async def test_exec_failures_that_raise(
    tg: Spawner, error: dict[str, Any], exc: type[Exception]
) -> None:
    with pytest.raises(exc):
        await make_core(FakeTransport(tg, error_script("exec", error))).exec(["/bin/x"], cwd="/d")


async def test_command_timeout(tg: Spawner) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await side.send(p.OUT, b"partial")
        await side.result(doc("exec", "timeout", cleanup=VERIFIED))

    with pytest.raises(SandboxTimeoutError) as info:
        await make_core(FakeTransport(tg, script)).exec(["sleep", "9"], timeout=2)
    assert info.value.reason == "command"
    assert info.value.truncated_output == "partial"


@pytest.mark.parametrize(
    ("error", "exc", "host_errno"),
    [
        (err("file", 2, "openat"), FileNotFoundError, errno.ENOENT),
        (err("file", 13, "openat"), PermissionError, errno.EACCES),
        (err("file", 20, "openat"), NotADirectoryError, errno.ENOTDIR),
        (err("isdir"), IsADirectoryError, errno.EISDIR),
        (err("file", 21, "openat"), IsADirectoryError, errno.EISDIR),
        (err("file", 40, "openat"), OSError, errno.ELOOP),
        (err("file", 6, "openat"), OSError, errno.ENXIO),
        # Not TimeoutError, which only the file deadline raises (8).
        (err("file", 110, "openat"), OSError, errno.ETIMEDOUT),
        (err("usernotsupported"), SandboxUserUnsupportedError, None),
    ],
)
@pytest.mark.parametrize("op", ["read", "write"])
async def test_file_errors(
    tg: Spawner, error: dict[str, Any], exc: type[Exception], host_errno: int | None, op: str
) -> None:
    c = make_core(FakeTransport(tg, error_script(op, error)))
    call = (
        c.read_file("some file", text=True, user=None)
        if op == "read"
        else c.write_file("some file", "x", user=None)
    )
    with pytest.raises(exc) as info:
        await call
    if host_errno is not None:
        assert isinstance(info.value, OSError)
        assert info.value.errno == host_errno
        assert info.value.filename == "some file"
        assert "some file" in str(info.value)
    if exc is OSError:
        assert type(info.value) is OSError


async def test_read_text_binary_and_too_large(tg: Spawner) -> None:
    def read_script(chunks: list[bytes], final: dict[str, Any]) -> Script:
        async def script(side: Launcher) -> None:
            await side.hello()
            await side.bind()
            header = parse_tlv(await side.expect(p.HEADER))
            assert u64(header[p.TAG_LIMIT][0]) == 100 * 1024 * 1024
            # file_timeout_s + 1 s per MiB of LIMIT
            assert u64(header[p.TAG_BUDGET_MS][0]) == 400_000
            await side.send(p.STARTED, struct.pack(">I", 7))
            for chunk in chunks:
                await side.send(p.FILE_DATA, chunk)
            await side.result(final)

        return script

    ok = doc("read", "ok")
    c = make_core(FakeTransport(tg, read_script([b"a\r\n", b"\xc3\xa9"], ok)))
    assert await c.read_file("f", text=True, user=None) == "a\r\né"
    c = make_core(FakeTransport(tg, read_script([b"\xc3\x28"], ok)))
    assert await c.read_file("f", text=False, user=None) == b"\xc3\x28"
    c = make_core(FakeTransport(tg, read_script([b"\xc3\x28"], ok)))
    with pytest.raises(UnicodeDecodeError):
        await c.read_file("f", text=True, user=None)
    too_large = doc("read", "error", error=err("toolarge"))
    c = make_core(FakeTransport(tg, read_script([], too_large)))
    with pytest.raises(OutputLimitExceededError, match="limit of 100 MiB was exceeded"):
        await c.read_file("f", text=True, user=None)


async def test_unrepresentable_users_never_open_a_session(tg: Spawner) -> None:
    transport = FakeTransport(tg, exec_script())
    c = make_core(transport)
    for user in ("", "a\0b", "u" * (p.MAX_USER + 1)):
        with pytest.raises(SandboxUserUnsupportedError):
            await c.exec(["true"], user=user)
    assert transport.sides == []


# --- fencing and verdicts -----------------------------------------------------------


async def test_instance_change_fences_before_bind(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello(OTHER)
        t, _ = await side.frame()
        assert t == p.CANCEL  # never BIND
        await side.result(doc(None, "cancelled", effects="none", cleanup=VERIFIED))

    transport = FakeTransport(tg, script)
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["true"])
    assert info.value.kind == "instance_mismatch"
    assert c.fences == [("instance_mismatch", "the launcher instance changed")]  # type: ignore[attr-defined]
    with pytest.raises(TransportError):
        await c.exec(["true"])
    assert len(transport.sides) == 1


async def test_unverified_cleanup_fences(tg: Spawner) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await side.result(doc("exec", "timeout", cleanup={"verified": False, "survivors": None}))

    c = make_core(FakeTransport(tg, script))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"], timeout=1)
    assert info.value.kind == "containment_unverified"
    assert c.fenced is not None


def after_header(final: Callable[[Launcher], Awaitable[None]]) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await final(side)

    return script


async def _frame_after_result(side: Launcher) -> None:
    await side.send(
        p.RESULT, json.dumps(doc("exec", "exited", exit_code=0, cleanup=VERIFIED)).encode()
    )
    await side.send(p.OUT, b"late")
    await side.finish()


async def _partial_frame_after_result(side: Launcher) -> None:
    await side.send(
        p.RESULT, json.dumps(doc("exec", "exited", exit_code=0, cleanup=VERIFIED)).encode()
    )
    await side.raw(b"\x12\x00")
    await side.finish()


async def _nonzero_exit(side: Launcher) -> None:
    await side.result(doc("exec", "exited", exit_code=0, cleanup=VERIFIED), status=1)


async def _invalid_result(side: Launcher) -> None:
    await side.send(p.RESULT, b'{"v":1}')
    await side.finish()


async def _eof_without_result(side: Launcher) -> None:
    await side.finish(None)


async def _bad_frame_type(side: Launcher) -> None:
    await side.raw(b"\x17\x00\x00\x00\x00")
    await side.finish()


async def _credit_overflow(side: Launcher) -> None:
    await side.send(p.CREDIT, struct.pack(">I", p.INITIAL_CREDIT))
    await side.result(doc("exec", "cancelled", cleanup=VERIFIED))


async def _ok_for_exec(side: Launcher) -> None:
    await side.result(doc("read", "ok"))


@pytest.mark.parametrize(
    ("final", "kind"),
    [
        (_frame_after_result, "integrity"),
        (_partial_frame_after_result, "integrity"),
        (_nonzero_exit, "integrity"),
        (_invalid_result, "protocol"),
        (_eof_without_result, "session_lost"),
        (_bad_frame_type, "protocol"),
        (_credit_overflow, "protocol"),
        (_ok_for_exec, "protocol"),
    ],
)
async def test_launcher_faults_after_dispatch_fence(
    tg: Spawner, fast: None, final: Callable[[Launcher], Awaitable[None]], kind: str
) -> None:
    c = make_core(FakeTransport(tg, after_header(final)))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == kind
    assert c.fenced is not None
    assert c.fences[0][0] == kind  # type: ignore[attr-defined]


async def test_started_before_header_is_a_violation(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.send(p.STARTED, struct.pack(">I", 1))
        await side.send(p.READY)
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.result(doc("exec", "cancelled", effects="none", cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, script))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "protocol"
    assert c.fenced is not None


async def test_zero_started_pid_stops_input(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.raw(struct.pack(">BII", p.STARTED, 4, 0) + struct.pack(">BII", p.CREDIT, 4, 100))
        await side.expect(p.CANCEL)
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    transport = FakeTransport(tg, script)
    c = make_core(transport)
    with pytest.raises(TransportError, match="STARTED is zero") as info:
        await c.exec(["cat"], input=b"data")
    assert info.value.kind == "protocol"
    assert c.fenced is not None
    assert [kind for kind, _ in transport.sides[0].frames] == [p.BIND, p.HEADER, p.CANCEL]


async def test_protocol_violation_during_data_stops_end(
    tg: Spawner, fast: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_sent = anyio.Event()
    fault_received = anyio.Event()
    credit_overflow = struct.pack(">BII", p.CREDIT, 4, p.INITIAL_CREDIT)
    real_send = FakeProcess.send
    real_receive = FakeProcess.receive

    async def send(self: FakeProcess, fragment: bytes) -> None:
        await real_send(self, fragment)
        if fragment[0] == p.DATA:
            data_sent.set()
            await fault_received.wait()

    async def receive(self: FakeProcess) -> bytes:
        chunk = await real_receive(self)
        if chunk == credit_overflow:
            # The reader handles this chunk before the writer can resume.
            fault_received.set()
        return chunk

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io(credit=p.INITIAL_CREDIT - 1)
        await data_sent.wait()
        await side.raw(credit_overflow)
        assert await side.expect(p.DATA) == b"data"
        await side.expect(p.CANCEL)
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    monkeypatch.setattr(FakeProcess, "send", send)
    monkeypatch.setattr(FakeProcess, "receive", receive)
    transport = FakeTransport(tg, script)
    c = make_core(transport)
    with pytest.raises(TransportError, match="CREDIT beyond the window") as info:
        await c.exec(["cat"], input=b"data")
    assert info.value.kind == "protocol"
    assert c.fenced is not None
    assert [kind for kind, _ in transport.sides[0].frames] == [p.BIND, p.HEADER, p.DATA, p.CANCEL]


async def test_read_beyond_limit_cancels_then_fences(tg: Spawner, fast: None) -> None:
    from inspect_ai.util._sandbox.limits import override_max_read_file_size

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.send(p.STARTED, struct.pack(">I", 1))
        await side.send(p.FILE_DATA, b"x" * 11)
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.result(doc("read", "error", error=err("toolarge")))

    c = make_core(FakeTransport(tg, script))
    with override_max_read_file_size(10), pytest.raises(TransportError) as info:
        await c.read_file("f", text=False, user=None)
    assert info.value.kind == "protocol"
    assert c.fenced is not None


async def test_write_success_needs_end(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.result(doc("write", "ok"))

    c = make_core(FakeTransport(tg, script))
    with pytest.raises(TransportError):
        await c.write_file("f", b"x" * 100, user=None)
    assert c.fenced is not None


async def test_launch_unknown_with_verified_cleanup_does_not_fence(tg: Spawner) -> None:
    async def final(side: Launcher) -> None:
        await side.result(doc("exec", "error", error=err("launch_unknown"), cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, after_header(final)))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "launcher_launch_unknown"
    assert c.fenced is None


# --- retries ------------------------------------------------------------------------


async def test_undispatched_failures_retry_twice(tg: Spawner, fast: None) -> None:
    async def no_hello(side: Launcher) -> None:
        await side.finish(1)

    async def internal(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.result(doc("exec", "error", effects="none", error=err("internal")))

    transport = FakeTransport(tg, REFUSE, no_hello, internal, exec_script(b"ok"))
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "launcher_internal"
    assert c.fenced is None
    transport = FakeTransport(tg, REFUSE, no_hello, exec_script(b"ok"))
    assert (await make_core(transport).exec(["x"])).stdout == "ok"
    assert transport._started == 3


async def test_dispatched_operations_are_never_retried(tg: Spawner, fast: None) -> None:
    transport = FakeTransport(tg, after_header(_eof_without_result), exec_script(b"ok"))
    c = make_core(transport)
    with pytest.raises(TransportError):
        await c.exec(["x"])
    assert transport._started == 1


async def test_user_errors_are_not_retried(tg: Spawner) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.result(doc("probe", "error", effects="none", error=err("usernotsupported")))

    transport = FakeTransport(tg, script)
    with pytest.raises(SandboxUserUnsupportedError):
        await make_core(transport).probe("ghost")
    assert transport._started == 1


async def test_probe_workdir_failure_is_configuration(tg: Spawner) -> None:
    transport = FakeTransport(tg, error_script("probe", err("cwd", 2, "chdir")))
    with pytest.raises(ConfigurationError, match="/w"):
        await make_core(transport).probe("nonroot")


# --- cancellation and deadlines ----------------------------------------------------


async def test_caller_cancellation_sends_cancel(tg: Spawner) -> None:
    got: list[int] = []

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io(credit=4)
        t, _ = await side.frame()
        got.append(t)
        t, _ = await side.frame()  # queued DATA is discarded; CANCEL is next
        got.append(t)
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, script))
    with anyio.move_on_after(0.3) as scope:
        await c.exec(["cat"], input=b"x" * 100)
    assert scope.cancelled_caught
    assert got == [p.DATA, p.CANCEL]
    assert c.fenced is None


async def test_cancellation_without_result_fences(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await anyio.sleep_forever()

    c = make_core(FakeTransport(tg, script))
    with anyio.move_on_after(0.2):
        await c.exec(["sleep"])
    assert c.fenced is not None
    assert c.fences[0][0] == "session_lost"  # type: ignore[attr-defined]


async def test_cancellation_inside_a_header_closes_input(tg: Spawner) -> None:
    seen: list[str] = []
    writing = anyio.Event()
    release = anyio.Event()

    async def slow(data: bytes) -> None:
        if data[0] == p.HEADER:
            writing.set()
            await release.wait()

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        try:
            while True:
                await side.frame()
        except HostEOF as eof:
            seen.append("partial" if eof.partial else "boundary")
        await side.result(doc("exec", "error", effects="none", error=err("badheader")))

    transport = FakeTransport(tg, script, on_send=slow)
    transport.max_fragment = BIND_FRAGMENT
    c = make_core(transport)
    async with anyio.create_task_group() as group:
        group.start_soon(lambda: c.exec(["x" * (2 * BIND_FRAGMENT)]))
        await writing.wait()
        group.cancel_scope.cancel()
        release.set()
    assert seen == ["partial"]
    assert all(t != p.CANCEL for t, _ in transport.sides[0].frames)
    assert c.fenced is None


async def test_host_deadline_without_response(tg: Spawner, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core_mod, "RESERVE_S", 0.3)
    monkeypatch.setattr(core_mod, "FRAGMENT_S", 0.2)

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, script), lifetime=1.5)
    start = time.monotonic()
    with pytest.raises(TransportError) as info:
        await c.exec(["sleep"])
    assert info.value.kind == "no_response"
    assert time.monotonic() - start < 3
    assert c.fenced is None


async def test_command_timeout_bounds_the_host_wait(
    tg: Spawner, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core_mod, "RESERVE_S", 0.3)
    monkeypatch.setattr(core_mod, "FRAGMENT_S", 0.2)

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        t, _ = await side.frame()  # silent until the host gives up
        assert t == p.CANCEL
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, script))  # an hour of lifetime
    start = time.monotonic()
    with pytest.raises(TransportError) as info:
        await c.exec(["sleep"], timeout=0.5)
    assert info.value.kind == "no_response"
    assert time.monotonic() - start < 3
    assert c.fenced is None


async def test_lifetime_checks_before_dispatch(tg: Spawner) -> None:
    transport = FakeTransport(tg, exec_script())
    c = make_core(transport, lifetime=100)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"], timeout=90)
    assert info.value.kind == "lifetime_exceeded"
    assert transport.sides == []
    with pytest.raises(ValueError, match="positive"):
        await c.exec(["x"], timeout=0)
    with pytest.raises(ValueError, match="NUL"):
        await c.exec(["a\0"])
    with pytest.raises(ValueError, match="name"):
        await c.exec(["x"], env={"A=B": "1"})


async def test_fence_closes_other_sessions(tg: Spawner, fast: None) -> None:
    async def slow(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    async def bad(side: Launcher) -> None:
        await anyio.sleep(0.1)
        await after_header(_nonzero_exit)(side)

    transport = FakeTransport(tg, slow, bad)
    c = make_core(transport)
    errors: list[str] = []

    async def run() -> None:
        try:
            await c.exec(["x"])
        except TransportError as exc:
            errors.append(exc.kind)

    async with anyio.create_task_group() as inner:
        inner.start_soon(run)
        await anyio.sleep(0.05)
        inner.start_soon(run)
    assert sorted(errors) == ["fenced", "integrity"]


# --- HELLO, binding and transport faults -------------------------------------------


async def test_malformed_hello_fences(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.send(p.HELLO, b"\x00\x02" + INSTANCE)
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.finish()

    transport = FakeTransport(tg, script)
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "protocol"
    assert c.fenced is not None
    assert len(transport.sides) == 1


async def test_second_hello_fences(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.hello()
        t, _ = await side.frame()
        assert t == p.CANCEL
        await side.result(doc("exec", "cancelled", effects="none", cleanup=VERIFIED))

    c = make_core(FakeTransport(tg, script))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "protocol"
    assert c.fenced is not None


async def test_failed_binding_check_stops_before_header(tg: Spawner, fast: None) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        t, _ = await side.frame()
        assert t == p.CANCEL  # never HEADER
        await side.result(doc("exec", "cancelled", effects="none", cleanup=VERIFIED))

    async def stale() -> None:
        raise RuntimeError("claim lost")

    transport = FakeTransport(tg, script)
    c = make_core(transport, before_header=stale)
    with pytest.raises(TransportError, match="claim lost") as info:
        await c.exec(["x"])
    assert info.value.kind == "binding"
    assert c.fenced is None
    assert len(transport.sides) == 1


class FailWrite:
    """Fails one host write: BIND, or the first, a middle or the final HEADER fragment."""

    def __init__(self, which: str) -> None:
        self.which = which
        self.remaining: int | None = None
        self.index = 0

    async def __call__(self, data: bytes) -> None:
        if self.which == "bind":
            hit = data[:1] == bytes([p.BIND])
        else:
            if self.remaining is None:
                if data[:1] != bytes([p.HEADER]):
                    return
                self.remaining = 5 + int(struct.unpack_from(">I", data, 1)[0])
                self.index = 0
            else:
                self.index += 1
            self.remaining -= len(data)
            final = self.remaining == 0
            hit = {
                "first-fragment": self.index == 0 and not final,
                "middle-fragment": self.index == 2 and not final,
                "final-fragment": final,
            }[self.which]
            if final or hit:
                self.remaining = None
        if hit:
            raise BrokenPipeError("launcher stdin closed")


@pytest.mark.parametrize(
    ("which", "dispatched"),
    [
        ("bind", False),
        ("first-fragment", False),
        ("middle-fragment", False),
        ("final-fragment", True),
    ],
)
async def test_header_write_failures(tg: Spawner, fast: None, which: str, dispatched: bool) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.send(p.READY)
        await anyio.sleep_forever()

    transport = FakeTransport(tg, script, on_send=FailWrite(which))
    transport.max_fragment = BIND_FRAGMENT
    c = make_core(transport)
    with pytest.raises(TransportError, match="BrokenPipeError") as info:
        await c.exec(["x" * (4 * BIND_FRAGMENT)])
    if dispatched:
        # The final fragment may have arrived before the error surfaced.
        assert info.value.kind == "session_lost"
        assert c.fenced is not None
        assert len(transport.sides) == 1
    else:
        assert info.value.kind == "write_failed"
        assert c.fenced is None
        assert len(transport.sides) == 3


async def test_write_failure_after_dispatch_fences(tg: Spawner, fast: None) -> None:
    async def broken_pipe(data: bytes) -> None:
        if data[:1] == bytes([p.DATA]):
            raise BrokenPipeError("launcher stdin closed")

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await anyio.sleep_forever()

    transport = FakeTransport(tg, script, on_send=broken_pipe)
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["cat"], input=b"data")
    assert info.value.kind == "session_lost"
    assert c.fenced is not None
    assert len(transport.sides) == 1


@pytest.mark.parametrize("trailing", ["clean", "bytes", "nonzero"])
async def test_result_during_failed_data_write(tg: Spawner, fast: None, trailing: str) -> None:
    writing = anyio.Event()
    finished = anyio.Event()

    async def fail_data(fragment: bytes) -> None:
        if fragment[0] == p.DATA:
            writing.set()
            await finished.wait()
            raise BrokenPipeError("launcher stdin closed")

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await writing.wait()
        await side.send(p.OUT, b"done")
        await side.send(
            p.RESULT, json.dumps(doc("exec", "exited", exit_code=3, cleanup=VERIFIED)).encode()
        )
        if trailing == "bytes":
            await side.raw(b"\x12\x00")
        await side.finish(status=int(trailing == "nonzero"))
        finished.set()

    transport = FakeTransport(tg, script, on_send=fail_data)
    c = make_core(transport)
    if trailing == "clean":
        result = await c.exec(["x"], input=b"data")
        assert (result.returncode, result.stdout) == (3, "done")
        assert c.fenced is None
    else:
        with pytest.raises(TransportError) as info:
            await c.exec(["x"], input=b"data")
        assert info.value.kind == "integrity"
        assert c.fenced is not None
    assert transport.sessions == 1


async def test_lost_acknowledgement_is_only_logged(
    tg: Spawner, fast: None, caplog: pytest.LogCaptureFixture
) -> None:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await side.send(p.OUT, b"done")
        await side.send(
            p.RESULT, json.dumps(doc("exec", "exited", exit_code=0, cleanup=VERIFIED)).encode()
        )
        await anyio.sleep_forever()

    c = make_core(FakeTransport(tg, script))
    r = await c.exec(["x"])
    assert (r.success, r.stdout) == (True, "done")
    assert c.fenced is None
    assert "not acknowledged" in caplog.text


@pytest.mark.parametrize("timeout_retry", [True, False])
async def test_timeout_retry_controls_response_timeouts(
    tg: Spawner, fast: None, timeout_retry: bool
) -> None:
    async def silent(side: Launcher) -> None:
        await anyio.sleep_forever()

    writes: list[bytes] = []

    async def record_write(frame: bytes) -> None:
        writes.append(frame)

    transport = FakeTransport(tg, silent, on_send=record_write)
    c = make_core(transport, connect_timeout=0.1)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"], timeout_retry=timeout_retry)
    assert info.value.kind == "no_response"
    assert c.fenced is None
    assert len(transport.sides) == (3 if timeout_retry else 1)
    assert writes == []
    assert all(proc.aborted for proc in transport.processes)


@pytest.mark.parametrize("kind", ["internal", "deadline"])
async def test_effect_free_launcher_failures_are_retried(
    tg: Spawner, fast: None, kind: str
) -> None:
    async def failing(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.result(doc("exec", "error", effects="none", error=err(kind)))

    transport = FakeTransport(tg, failing, exec_script(b"ok"))
    assert (await make_core(transport).exec(["x"])).stdout == "ok"
    assert len(transport.sides) == 2


async def test_launcher_failures_with_possible_effects_are_not_retried(
    tg: Spawner, fast: None
) -> None:
    async def failing(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.result(doc("exec", "error", effects="possible", error=err("internal")))

    transport = FakeTransport(tg, failing, exec_script(b"ok"))
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "launcher_internal"
    assert c.fenced is None
    assert len(transport.sides) == 1


def test_budget_stays_on_the_wire_for_an_unbounded_lifetime(tg: Spawner) -> None:
    c = make_core(FakeTransport(tg, REFUSE))
    c.lifetime_deadline = math.inf
    op = core_mod._Op(mode=p.Mode.PROBE, user=None, user_bytes=None)
    assert c.budget_ms(op) == p.MAX_DURATION_MS


def test_budget_accounts_for_fragments_and_file_size() -> None:
    class Sized(Transport):
        max_fragment = BIND_FRAGMENT

        async def start(self) -> LauncherProcess:
            raise AssertionError

    c = SandboxCore(
        Sized(),
        CoreSettings(workdir="/w", file_timeout_s=300),
        lifetime_deadline=time.monotonic() + 100,
        limiter=anyio.Semaphore(1),
    )
    op = core_mod._Op(mode=p.Mode.EXEC, user=None, user_bytes=None, argv=[b"x"])
    op.header_len = BIND_FRAGMENT - 64
    one = c.budget_ms(op)
    assert 77_000 < one <= 78_000  # 100 s - 20 s reserve - 2 s per fragment
    op.header_len += 1
    assert 1_990 < one - c.budget_ms(op) <= 2_010
    op = core_mod._Op(mode=p.Mode.WRITE, user=None, user_bytes=None, path=b"f", file_bytes=0)
    op.header_len = 10
    assert abs(c.budget_ms(op) - one) <= 5  # the lifetime bound is lower than 300 s
    c.lifetime_deadline = time.monotonic() + 3600
    assert c.budget_ms(op) == 300_000
    op.file_bytes = 5 * 1024 * 1024 + 1
    assert c.budget_ms(op) == 306_000


# --- replay, binding and teardown boundaries ------------------------------------


@pytest.mark.parametrize("mode", ["exec", "read"])
async def test_no_effects_after_started_is_never_replayed(
    tg: Spawner, fast: None, mode: str
) -> None:
    async def contradicted(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        if mode == "exec":
            await side.start_io()
            await side.read_input()
            await side.send(p.OUT, b"observed output")
        else:
            await side.send(p.STARTED, struct.pack(">I", 1))
            await side.send(p.FILE_DATA, b"observed data")
        await side.result(doc(mode, "error", effects="none", error=err("internal")))

    transport = FakeTransport(tg, contradicted, exec_script(b"second execution"))
    c = make_core(transport)
    call = c.exec(["x"]) if mode == "exec" else c.read_file("/f", text=False, user=None)
    with pytest.raises(TransportError, match="no effects after STARTED") as info:
        await call
    assert info.value.kind == "protocol"
    assert c.fenced is not None
    assert len(transport.sides) == 1


async def test_outcomes_need_the_header(tg: Spawner, fast: None) -> None:
    probe = {
        "uid": 0,
        "gid": 0,
        "groups": [0],
        "no_new_privs": True,
        "arch": "arm64",
        "release": "6.8",
    }

    async def early(side: Launcher) -> None:
        await side.hello()
        await side.expect(p.BIND)
        await side.result(doc("probe", "ok", effects="none", probe=probe))

    transport = FakeTransport(tg, early)
    c = make_core(transport, instance=None)
    with pytest.raises(TransportError, match="ok before the HEADER") as info:
        await c.probe("nonroot", first=True)
    assert info.value.kind == "protocol"
    assert c.fenced is not None
    assert len(transport.sides) == 1


def cancel_before_header() -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        t, _ = await side.frame()
        assert t == p.CANCEL  # never HEADER
        await side.result(doc("exec", "cancelled", effects="none", cleanup=VERIFIED))

    return script


async def test_binding_check_mismatch_fences(tg: Spawner, fast: None) -> None:
    async def replaced() -> None:
        raise TransportError("owner chain changed", kind="instance_mismatch")

    transport = FakeTransport(tg, cancel_before_header())
    c = make_core(transport, before_header=replaced)
    with pytest.raises(TransportError, match="owner chain changed") as info:
        await c.exec(["x"])
    assert info.value.kind == "instance_mismatch"
    assert c.fenced_kind == "instance_mismatch"
    assert c.fences[0][0] == "instance_mismatch"  # type: ignore[attr-defined]
    assert len(transport.sides) == 1
    with pytest.raises(TransportError) as again:
        await c.exec(["x"])
    assert again.value.kind == "instance_mismatch"
    assert len(transport.sides) == 1


@pytest.mark.parametrize(
    ("error", "fenced", "sessions"),
    [
        (BindingError("the pod was replaced"), True, 1),
        (BindingError("API unavailable", kind="connect", fence=False, retryable=True), False, 3),
        (BindingError("forbidden", kind="authorization", fence=False), False, 1),
    ],
    ids=["mismatch", "retryable", "final"],
)
async def test_binding_errors_before_header_fence_only_on_a_mismatch(
    tg: Spawner, fast: None, error: BindingError, fenced: bool, sessions: int
) -> None:
    async def check() -> None:
        raise error

    transport = FakeTransport(tg, cancel_before_header())
    c = make_core(transport, before_header=check)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == error.kind
    assert info.value.retryable is (error.retryable and not error.fence)
    assert (c.fenced is not None) is fenced
    assert len(transport.sides) == sessions
    if fenced:
        assert c.fences[0][0] == "binding"  # type: ignore[attr-defined]


class Inner(Transport):
    """Counts starts; the bound transport must not reach it after a failed check."""

    def __init__(self) -> None:
        self.starts = 0

    async def start(self) -> LauncherProcess:
        self.starts += 1
        raise TransportStartError("inner transport reached", kind="connect", retryable=False)


@pytest.mark.parametrize(
    ("error", "kind", "retryable", "fenced"),
    [
        (BindingError("the claim was deleted or replaced"), "binding", False, True),
        (
            BindingError("no answer", kind="connect", fence=False, retryable=True),
            "connect",
            True,
            False,
        ),
    ],
    ids=["mismatch", "unverified"],
)
async def test_bound_transport_checks_before_it_opens(
    tg: Spawner, fast: None, error: BindingError, kind: str, retryable: bool, fenced: bool
) -> None:
    calls = 0

    async def verify() -> None:
        nonlocal calls
        calls += 1
        raise error

    inner = Inner()
    bound = BoundTransport(inner, verify)
    assert bound.max_fragment == inner.max_fragment
    with pytest.raises(TransportStartError) as start:
        await bound.start()
    assert (start.value.kind, start.value.retryable, start.value.fence) == (kind, retryable, fenced)
    c = make_core(bound)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == kind
    assert inner.starts == 0
    assert (c.fenced is not None) is fenced
    # Fenced: no further attempt. Unverified: the core's retries ran the check again.
    assert calls == (2 if fenced else 4)


async def test_bound_transport_opens_after_a_passing_check(tg: Spawner, fast: None) -> None:
    order: list[str] = []

    async def verify() -> None:
        order.append("verify")

    inner = Inner()
    with pytest.raises(TransportError):
        await make_core(BoundTransport(inner, verify)).exec(["x"])
    assert inner.starts == 1
    assert order == ["verify"]


@pytest.mark.parametrize(
    ("failure", "timeout_retry", "sessions"),
    [("hang", True, 3), ("hang", False, 1), ("retryable", False, 3), ("final", True, 1)],
)
async def test_binding_check_is_bounded_and_typed(
    tg: Spawner,
    fast: None,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    timeout_retry: bool,
    sessions: int,
) -> None:
    monkeypatch.setattr(core_mod, "PHASE_S", 0.2)

    async def check() -> None:
        if failure == "hang":
            await anyio.sleep_forever()
        raise TransportError("API unavailable", kind="binding", retryable=failure == "retryable")

    transport = FakeTransport(tg, cancel_before_header())
    c = make_core(transport, before_header=check)
    start = time.monotonic()
    with pytest.raises(TransportError) as info:
        await c.exec(["x"], timeout_retry=timeout_retry)
    assert info.value.kind == "binding"
    assert c.fenced is None
    assert len(transport.sides) == sessions
    assert time.monotonic() - start < 3


async def test_status_failures_after_result_are_only_logged(
    tg: Spawner, fast: None, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def reset(self: FakeProcess) -> int | None:
        raise ConnectionResetError("exit-status RPC reset")

    async def failing_abort(self: FakeProcess) -> None:
        self.side.h2l_send.close()
        self.side.l2h_recv.close()
        raise OSError("teardown failed")

    monkeypatch.setattr(FakeProcess, "wait", reset)
    monkeypatch.setattr(FakeProcess, "abort", failing_abort)
    transport = FakeTransport(tg, exec_script(b"delivered"))
    c = make_core(transport)
    r = await c.exec(["x"])
    assert (r.success, r.stdout) == (True, "delivered")
    assert c.fenced is None
    assert "ConnectionResetError: exit-status RPC reset" in caplog.text
    assert "teardown failed" in caplog.text


async def test_stdout_read_failure_after_result_is_only_logged(
    tg: Spawner, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    real_receive = FakeProcess.receive

    async def reset(self: FakeProcess) -> bytes:
        chunk = await real_receive(self)
        if not chunk:
            raise ConnectionResetError("stdout reset")
        return chunk

    monkeypatch.setattr(FakeProcess, "receive", reset)
    c = make_core(FakeTransport(tg, exec_script(b"delivered")))
    result = await c.exec(["x"])
    assert (result.success, result.stdout) == (True, "delivered")
    assert c.fenced is None
    assert "ConnectionResetError: stdout reset" in caplog.text


async def test_input_stops_at_the_host_deadline(
    tg: Spawner, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core_mod, "RESERVE_S", 0.2)
    monkeypatch.setattr(core_mod, "FRAGMENT_S", 0.1)
    got = bytearray()

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        while True:
            t, payload = await side.frame()
            if t == p.CANCEL:
                break
            if t == p.DATA:
                got.extend(payload)
                await side.send(p.CREDIT, struct.pack(">I", len(payload)))
        await side.result(doc("exec", "cancelled", cleanup=VERIFIED))

    async def slow(data: bytes) -> None:
        if data[:1] == bytes([p.DATA]):
            await anyio.sleep(0.05)

    data = b"x" * (40 * core_mod.DATA_CHUNK)  # two seconds of slow writes
    c = make_core(FakeTransport(tg, script, on_send=slow))
    start = time.monotonic()
    with pytest.raises(TransportError) as info:
        await c.exec(["cat"], input=data, timeout=0.1)
    # FRAGMENT_S + timeout + RESERVE_S is 0.4 s; one write may finish after it.
    assert time.monotonic() - start < 1.0
    assert info.value.kind == "no_response"
    assert 0 < len(got) < len(data)
    assert c.fenced is None


async def test_cancellation_during_a_stalled_write_fences(
    tg: Spawner, fast: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core_mod, "FRAGMENT_S", 0.1)
    stalled = anyio.Event()
    writes: list[bytes] = []
    real_send = FakeProcess.send

    async def partial(self: FakeProcess, data: bytes) -> None:
        writes.append(data)
        if data[:1] == bytes([p.DATA]):
            # Part of the frame reaches the launcher, then the stream stalls.
            await self.side.h2l_send.send(data[:6])
            stalled.set()
            await anyio.sleep_forever()
        await real_send(self, data)

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await anyio.sleep_forever()

    monkeypatch.setattr(FakeProcess, "send", partial)
    transport = FakeTransport(tg, script)
    c = make_core(transport)
    async with anyio.create_task_group() as group:
        group.start_soon(lambda: c.exec(["cat"], input=b"sample input"))
        await stalled.wait()
        group.cancel_scope.cancel()
    assert writes[-1][:1] == bytes([p.DATA])  # nothing follows a partial frame
    assert c.fenced is not None
    assert c.fences[0][0] == "session_lost"  # type: ignore[attr-defined]


# --- start failures, lifetime and undelivered input (DESIGN.md, 5.6, 7.8, 13) -----


@pytest.mark.parametrize(
    ("failure", "kind", "starts", "retryable"),
    [
        (
            TransportStartError("denied", kind="authorization", retryable=False),
            "authorization",
            1,
            False,
        ),
        (TransportStartError("pod is gone", kind="binding", retryable=False), "binding", 1, False),
        (TransportStartError("rate limited"), "connect", 3, True),
        (OSError("reset before the upgrade"), "connect", 3, True),
    ],
    ids=["authorization", "binding", "retryable", "unknown"],
)
async def test_start_failures_keep_their_kind_and_retry_flag(
    tg: Spawner, fast: None, failure: Exception, kind: str, starts: int, retryable: bool
) -> None:
    transport = FakeTransport(tg, failure)
    c = make_core(transport)
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert (info.value.kind, info.value.retryable) == (kind, retryable)
    assert transport._started == starts
    assert c.fenced is None


async def test_configuration_errors_from_start_pass_through(tg: Spawner, fast: None) -> None:
    failure = ConfigurationError("the kubeconfig context names no cluster")
    transport = FakeTransport(tg, failure)
    with pytest.raises(ConfigurationError) as info:
        await make_core(transport).probe(None)
    assert info.value is failure
    assert transport._started == 1


@pytest.mark.parametrize(
    "seconds",
    [10_000_000_000, 1e308, sys.float_info.max, math.inf, p.MAX_DURATION_MS / 1000],
    ids=["1e10", "1e308", "float-max", "inf", "ceiling"],
)
async def test_timeouts_beyond_the_wire_limit_exceed_the_lifetime(
    tg: Spawner, seconds: float
) -> None:
    transport = FakeTransport(tg, exec_script())
    with pytest.raises(TransportError) as info:
        await make_core(transport).exec(["x"], timeout=seconds)
    assert info.value.kind == "lifetime_exceeded"
    assert transport._started == 0


def _short_lifetime(extra: float) -> float:
    """A lifetime leaving ``extra`` seconds of budget for a one-fragment HEADER."""
    return core_mod.RESERVE_S + core_mod.FRAGMENT_S + extra


async def test_retry_delay_must_fit_the_lifetime(
    tg: Spawner, fast: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core_mod, "RETRY_BACKOFF_S", (0.2, 0.2))
    transport = FakeTransport(tg, REFUSE, exec_script(b"ok"))
    c = make_core(transport, lifetime=_short_lifetime(0.1))
    with pytest.raises(TransportError) as info:
        await c.exec(["x"])
    assert info.value.kind == "connect"
    assert transport._started == 1


async def test_retry_rechecks_the_lifetime_after_the_delay(
    tg: Spawner, fast: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core_mod, "RETRY_BACKOFF_S", (0.3, 0.3))
    transport = FakeTransport(tg, REFUSE, exec_script(b"ok"))
    c = make_core(transport)
    refused = anyio.Event()
    start = transport.start

    async def counted_start() -> LauncherProcess:
        refused.set()
        return await start()

    transport.start = counted_start  # type: ignore[method-assign]

    async def expire_during_the_delay() -> None:
        await refused.wait()
        await anyio.sleep(0.1)
        c.lifetime_deadline = time.monotonic()

    async with anyio.create_task_group() as group:
        group.start_soon(expire_during_the_delay)
        with pytest.raises(TransportError) as info:
            await c.exec(["x"])
    assert info.value.kind == "connect"
    assert transport._started == 1


async def test_slot_wait_rechecks_the_lifetime(tg: Spawner, fast: None) -> None:
    transport = FakeTransport(tg, exec_script(b"ok"))
    c = make_core(transport, lifetime=_short_lifetime(0.3))
    c.limiter = anyio.Semaphore(1)
    await c.limiter.acquire()
    kinds: list[str] = []

    async def call() -> None:
        with pytest.raises(TransportError) as info:
            await c.exec(["x"])
        kinds.append(info.value.kind)

    async with anyio.create_task_group() as group:
        group.start_soon(call)
        await anyio.sleep(0.5)  # the lifetime runs out while the call waits
        c.limiter.release()
    assert kinds == ["lifetime_exceeded"]
    assert transport._started == 0


def _input_never_arrives(
    op: str, final: dict[str, Any]
) -> tuple[Script, Callable[[bytes], Awaitable[None]]]:
    """The first DATA write fails; the launcher then ends the operation."""
    writing = anyio.Event()

    async def fail_data(fragment: bytes) -> None:
        if fragment[0] == p.DATA:
            writing.set()
            raise BrokenPipeError("launcher stdin closed")

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await writing.wait()
        if op == "exec":
            await side.send(p.OUT, b"partial")
        await side.result(final)

    return script, fail_data


@pytest.mark.parametrize("status", ["timeout", "cancelled"])
@pytest.mark.parametrize("op", ["exec", "write"])
async def test_deadline_after_undelivered_input_is_infrastructure(
    tg: Spawner, fast: None, op: str, status: str
) -> None:
    script, fail_data = _input_never_arrives(op, doc(op, status, cleanup=VERIFIED))
    transport = FakeTransport(tg, script, on_send=fail_data)
    c = make_core(transport)
    call = (
        c.exec(["cat"], input=b"data", timeout=5)
        if op == "exec"
        else c.write_file("f", b"data", user=None)
    )
    with pytest.raises(TransportError) as info:
        await call
    assert (info.value.kind, info.value.retryable) == ("write_failed", False)
    assert "BrokenPipeError" in str(info.value)
    assert f"ended with {status}" in str(info.value)
    assert c.fenced is None
    assert transport.sessions == 1


@pytest.mark.parametrize(
    ("final", "returncode"),
    [
        (doc("exec", "exited", exit_code=3, cleanup=VERIFIED), 3),
        (doc("exec", "signaled", signal=9, cleanup=VERIFIED), 137),
    ],
    ids=["exited", "signaled"],
)
async def test_own_exit_after_undelivered_input_is_honored(
    tg: Spawner, fast: None, final: dict[str, Any], returncode: int
) -> None:
    script, fail_data = _input_never_arrives("exec", final)
    transport = FakeTransport(tg, script, on_send=fail_data)
    c = make_core(transport)
    result = await c.exec(["head", "-c1"], input=b"data", timeout=5)
    assert (result.returncode, result.stdout) == (returncode, "partial")
    assert c.fenced is None
    assert transport.sessions == 1
