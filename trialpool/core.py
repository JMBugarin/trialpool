"""The launcher session core (DESIGN.md, sections 5, 7, 8 and 13).

``SandboxCore`` runs each operation as one TPL/1 session over a
``Transport``: it checks the launcher instance from HELLO, binds the user,
waits for stage 1 to verify it, sends the HEADER only then, moves input
under the launcher's credit window, collects output and turns the strict
RESULT into Inspect's contract. Anything it cannot prove safe fences the
environment: an operation that may have started without a valid RESULT,
unverified containment, a launcher that breaks the protocol or a changed
instance. A fenced environment rejects every later call.
"""

from __future__ import annotations

import errno as _errno
import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final, Literal

import anyio
import anyio.lowlevel
from inspect_ai.util import (
    ExecResult,
    OutputLimitExceededError,
    SandboxEnvironmentLimits,
    SandboxTimeoutError,
    SandboxUserUnsupportedError,
)

from trialpool import protocol as p
from trialpool._linux_errno import linux_strerror, os_error
from trialpool.errors import ConfigurationError, Phase, TransportError
from trialpool.transport.base import (
    BindingError,
    LauncherProcess,
    Transport,
    TransportStartError,
)

log = logging.getLogger(__name__)

#: Time kept back from every budget to cancel, contain and acknowledge.
RESERVE_S: Final = 20.0
#: The longest one transport write may take.
FRAGMENT_S: Final = 2.0
#: The host's limit for the BIND-to-READY phase, matching the launcher's.
PHASE_S: Final = 30.0
#: How long to wait for end of stream and exit status after RESULT.
ACK_S: Final = 2.0
#: How long a fence holds the failure while retirement is attempted.
RECOVERY_S: Final = 30.0
#: Largest DATA payload sent; with its frame head it is one fragment.
DATA_CHUNK: Final = 256 * 1024
#: Delays before the two retries of a definitely undispatched operation.
RETRY_BACKOFF_S: Final = (0.5, 1.0)
#: Launcher stderr kept for diagnostics.
DIAG_BYTES: Final = 4096
_MiB: Final = 1 << 20

BeforeHeader = Callable[[], Awaitable[None]]
OnFence = Callable[[str, str], Awaitable[None]]


@dataclass(frozen=True)
class CoreSettings:
    """What every session needs from the environment's configuration."""

    #: Absolute WORKDIR; relative paths and cwd resolve against it.
    workdir: str
    connect_timeout_s: float = 30.0
    file_timeout_s: float = 300.0
    no_new_privs: bool = True


@dataclass(frozen=True)
class ProbeReport:
    """A successful probe and the launcher instance that answered it."""

    probe: p.Probe
    instance: bytes


def fs_bytes(value: str | bytes, what: str) -> bytes:
    """Encode a path, argument or name as filesystem bytes (DESIGN.md, 5.3)."""
    raw = value.encode("utf-8", "surrogateescape") if isinstance(value, str) else bytes(value)
    if b"\0" in raw:
        raise ValueError(f"{what} contains a NUL character")
    return raw


@dataclass
class _Op:
    mode: p.Mode
    user: str | None
    user_bytes: bytes | None
    argv: list[bytes] | None = None
    env: list[bytes] | None = None
    cwd: bytes | None = None
    timeout_ms: int | None = None
    path: bytes | None = None
    limit: int | None = None
    data: bytes = b""
    output_limit: int = 0
    file_bytes: int | None = None
    first_probe: bool = False
    timeout_retry: bool = True
    header_len: int = 0

    def header(self, workdir: bytes, budget_ms: int) -> bytes:
        return p.encode_header(
            self.mode,
            workdir=workdir,
            budget_ms=budget_ms,
            argv=self.argv,
            env=self.env,
            cwd=self.cwd,
            timeout_ms=self.timeout_ms,
            path=self.path,
            limit=self.limit,
        )


class _Tail:
    """Keeps the last ``limit`` bytes of a stream and counts the rest."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.total = 0
        self._buf = bytearray()

    def add(self, data: bytes) -> None:
        self.total += len(data)
        if self.limit <= 0:
            return
        self._buf += data
        if len(self._buf) > 2 * self.limit + p.MAX_DATA:
            del self._buf[: len(self._buf) - self.limit]

    def value(self) -> bytes:
        if self.limit <= 0:
            return b""
        return bytes(self._buf[-self.limit :])

    @property
    def dropped(self) -> int:
        return self.total - len(self.value())


class _HostAbort(Exception):
    """The host stops a session: a deadline, a broken stream or a failed check."""

    def __init__(
        self, reason: str, kind: str, *, transient: bool = False, timeout: bool = False
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.kind = kind
        self.transient = transient
        self.timeout = timeout


@dataclass
class _Verdict:
    """How one session ended, for the retry, fence and mapping decisions."""

    failure: str | None = None
    kind: str = "session_lost"
    fence: bool = False
    retry: bool = False
    timeout: bool = False


class _Session:
    """One TPL/1 session: a single attempt at one operation."""

    def __init__(self, core: SandboxCore, op: _Op) -> None:
        self.core = core
        self.op = op
        self.proc: LauncherProcess | None = None
        self.scope = anyio.CancelScope()
        self._changed = anyio.Event()
        self._readers = anyio.CancelScope(shield=True)
        self._stderr_scope = anyio.CancelScope(shield=True)
        self._decoder = p.FrameDecoder()
        # What the launcher has sent.
        self.hello_received = False
        self.hello: bytes | None = None
        self.ready = False
        self.started = False
        self.result: p.Result | None = None
        self.credit = 0
        self.eof = False
        self.dead: str | None = None
        self.violation: str | None = None
        self.integrity: str | None = None
        self.exit_status: int | None = None
        # What the host has sent.
        self.bind_sent = False
        self.header: Literal["none", "partial", "attempted"] = "none"
        self.end_sent = False
        self.cancel_sent = False
        self.input_closed = False
        self.write_broken: str | None = None
        # Outcome.
        self.abort: _HostAbort | None = None
        self.cancelled = False
        self.deadline = 0.0
        self.stdout = _Tail(op.output_limit)
        self.stderr = _Tail(op.output_limit)
        self.data = bytearray()
        self.diag = _Tail(DIAG_BYTES)

    # --- plumbing -------------------------------------------------------------

    def _done(self) -> bool:
        return self.result is not None

    @property
    def _proc(self) -> LauncherProcess:
        if self.proc is None:
            raise RuntimeError("launcher session is not open")
        return self.proc

    def _notify(self) -> None:
        self._changed.set()
        self._changed = anyio.Event()

    def _check_stream(self) -> None:
        if self.violation is not None:
            raise _HostAbort(f"launcher broke the protocol: {self.violation}", "protocol")
        if self.integrity is not None:
            raise _HostAbort(f"launcher integrity failure: {self.integrity}", "integrity")
        if self.dead is not None and not self._done():
            raise _HostAbort(self.dead, "session_lost", transient=self.header != "attempted")

    async def _wait_until(self, ready: Callable[[], bool], deadline: float, what: str) -> None:
        while True:
            self._check_stream()
            if ready():
                return
            event = self._changed
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _HostAbort(
                    f"no {what} from the launcher in time",
                    "no_response",
                    transient=True,
                    timeout=True,
                )
            with anyio.move_on_after(remaining):
                await event.wait()

    async def _send(self, fragment: bytes) -> None:
        """Write one fragment. It is never interrupted part way."""
        if self.write_broken is not None:
            raise _HostAbort(
                f"launcher input is broken: {self.write_broken}", "write_failed", transient=True
            )
        with anyio.CancelScope(shield=True):
            try:
                with anyio.fail_after(FRAGMENT_S):
                    await self._proc.send(fragment)
            except Exception as exc:
                self.write_broken = (
                    f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                )
                raise _HostAbort(
                    f"writing to the launcher failed: {self.write_broken}",
                    "write_failed",
                    transient=True,
                ) from exc

    async def _send_control(self, frame_type: int, payload: bytes = b"") -> None:
        await self._send(p.encode_frame(frame_type, payload))

    # --- readers --------------------------------------------------------------

    async def _pump_stdout(self) -> None:
        proc = self._proc
        with self._readers:
            try:
                while True:
                    chunk = await proc.receive()
                    if not chunk:
                        self._on_eof()
                        return
                    if self.result is not None:
                        self.integrity = "bytes after RESULT"
                        return
                    for frame in self._decoder.feed(chunk):
                        self._on_frame(frame)
                    if self._done() and self._decoder.pending:
                        self.integrity = "bytes after RESULT"
                        return
                    self._notify()
            except p.ProtocolError as exc:
                if self.result is not None:
                    self.integrity = f"bytes after RESULT ({exc})"
                else:
                    self.violation = self.violation or str(exc)
                    self.dead = f"launcher output is not TPL/1: {exc}"
            except Exception as exc:
                self.dead = f"reading launcher output failed: {type(exc).__name__}: {exc}"
            finally:
                self._notify()

    def _on_eof(self) -> None:
        if self._decoder.pending:
            if self.result is not None:
                self.integrity = "partial frame after RESULT"
            else:
                self.violation = self.violation or "stream ended inside a frame"
                self.dead = "launcher output ended inside a frame"
        elif self.result is None:
            self.dead = "launcher output ended before RESULT"
        self.eof = True

    async def _pump_stderr(self) -> None:
        proc = self._proc
        with self._stderr_scope:
            try:
                while chunk := await proc.receive_stderr():
                    self.diag.add(chunk)
            except Exception as exc:
                log.debug("launcher stderr failed: %s", exc)

    def _on_frame(self, frame: p.Frame) -> None:
        if self.result is not None:
            self.integrity = f"frame 0x{frame.type:02x} after RESULT"
            return
        mode = self.op.mode
        t, payload = frame.type, frame.payload
        if t == p.HELLO:
            if self.hello_received:
                self._violate("a second HELLO")
                return
            self.hello_received = True
            try:
                self.hello = p.parse_hello(payload)
            except p.ProtocolError as exc:
                self._violate(str(exc))
        elif self.hello is None:
            self._violate(f"frame 0x{t:02x} before HELLO")
        elif t == p.RESULT:
            try:
                self.result = p.decode_result(payload)
            except p.ProtocolError as exc:
                self._violate(f"invalid RESULT: {exc}")
        elif t == p.READY:
            if self.ready or not self.bind_sent:
                self._violate("unexpected READY")
            else:
                self.ready = True
        elif t == p.STARTED:
            if self.started or self.header != "attempted" or mode is p.Mode.PROBE:
                self._violate("unexpected STARTED")
            else:
                try:
                    p.parse_u32(payload, "STARTED")
                except p.ProtocolError as exc:
                    self._violate(str(exc))
                else:
                    self.started = True
        elif t == p.CREDIT:
            try:
                grant = p.parse_u32(payload, "CREDIT")
            except p.ProtocolError as exc:
                self._violate(str(exc))
                return
            if not self.started or mode not in (p.Mode.EXEC, p.Mode.WRITE):
                self._violate("unexpected CREDIT")
            elif self.credit + grant > p.INITIAL_CREDIT:
                self._violate("CREDIT beyond the window")
            else:
                self.credit += grant
        elif t in (p.OUT, p.ERR):
            if not self.started or mode is not p.Mode.EXEC:
                self._violate(f"unexpected {'OUT' if t == p.OUT else 'ERR'}")
            elif self.violation is None:
                (self.stdout if t == p.OUT else self.stderr).add(payload)
        elif t == p.FILE_DATA:
            if not self.started or mode is not p.Mode.READ:
                self._violate("unexpected file DATA")
            elif self.op.limit is not None and len(self.data) + len(payload) > self.op.limit:
                self._violate("file DATA beyond LIMIT")
            elif self.violation is None:
                self.data += payload

    def _violate(self, what: str) -> None:
        if self.violation is None:
            self.violation = what

    # --- the session ----------------------------------------------------------

    async def run(self) -> None:
        """Run the session. Raises only the caller's cancellation.

        However the caller's cancellation lands, the session's outcome is
        assessed first and fences the environment when it must (7.6).
        """
        self.core._opened(self)
        try:
            with self.scope:
                await self._run()
        except anyio.get_cancelled_exc_class():
            self.cancelled = True
            with anyio.CancelScope(shield=True):
                verdict = self.assess()
                if verdict.fence:
                    await self.core.fence(
                        verdict.failure or "session lost", verdict.kind, origin=self
                    )
            raise
        finally:
            self.core._closed_session(self)

    async def _run(self) -> None:
        start = time.monotonic()
        try:
            with anyio.fail_after(self.core.settings.connect_timeout_s):
                self.proc = await self.core.transport.start()
        except ConfigurationError:
            raise
        except TransportStartError as exc:
            # The transport classified a definite non-start (section 13).
            reason = f"starting the launcher failed: {exc}"
            if exc.fence:
                # The target is not the bound one: nothing reached it (12.6).
                await self.core.fence(reason, exc.kind, origin=self)
            self.abort = _HostAbort(reason, exc.kind, transient=exc.retryable and not exc.fence)
            return
        except Exception as exc:
            reason = (
                "timed out" if isinstance(exc, TimeoutError) else f"{type(exc).__name__}: {exc}"
            )
            self.abort = _HostAbort(
                f"starting the launcher failed: {reason}",
                "connect",
                transient=True,
                timeout=isinstance(exc, TimeoutError),
            )
            return
        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(self._pump_stdout)
                tg.start_soon(self._pump_stderr)
                try:
                    try:
                        await self._protocol(start)
                    except _HostAbort as exc:
                        self.abort = exc
                        with anyio.CancelScope(shield=True):
                            await self._cancel_and_drain()
                    else:
                        with anyio.CancelScope(shield=True):
                            await self._after_result()
                except anyio.get_cancelled_exc_class():
                    self.cancelled = True
                    with anyio.CancelScope(shield=True):
                        await self._cancel_and_drain()
                    raise
                finally:
                    self._readers.cancel()
                    self._stderr_scope.cancel()
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self.proc.abort()
                except Exception as exc:
                    log.warning("tearing down the launcher session failed: %s", exc)

    async def _protocol(self, start: float) -> None:
        core, op = self.core, self.op
        await self._wait_until(
            lambda: self.hello is not None, start + core.settings.connect_timeout_s, "HELLO"
        )
        if self.hello is None:
            raise _HostAbort("no HELLO", "no_response")
        if core.instance is None:
            if not op.first_probe:
                raise _HostAbort("no launcher instance is bound to this environment", "unbound")
        elif self.hello != core.instance:
            await core.fence("the launcher instance changed", "instance_mismatch", origin=self)
            raise _HostAbort("the launcher instance changed", "instance_mismatch")
        instance = self.hello if core.instance is None else core.instance
        bind = p.encode_bind(
            op.mode, instance, user=op.user_bytes, no_new_privs=core.settings.no_new_privs
        )
        self.bind_sent = True
        await self._send_control(p.BIND, bind)
        await self._wait_until(
            lambda: self.ready or self.result is not None, time.monotonic() + PHASE_S, "READY"
        )
        if self.result is not None:
            return
        if core.before_header is not None:
            await self._check_binding(core.before_header)
        budget_ms = core.budget_ms(op)
        if budget_ms <= 0:
            raise _HostAbort(
                "the sandbox lifetime cannot accommodate this operation", "lifetime_exceeded"
            )
        if op.timeout_ms is not None and op.timeout_ms >= budget_ms:
            raise _HostAbort(
                f"the remaining sandbox lifetime cannot accommodate a {op.timeout_ms} ms timeout",
                "lifetime_exceeded",
            )
        header = p.encode_frame(p.HEADER, op.header(core.workdir, budget_ms))
        size = core._fragment_size
        pieces = [header[i : i + size] for i in range(0, len(header), size)]
        for i, piece in enumerate(pieces):
            # Each fragment write is shielded, so cancellation lands here,
            # between fragments (5.5).
            await anyio.lowlevel.checkpoint()
            self._check_stream()
            if self._done():
                break
            if i == len(pieces) - 1:
                self.header = "attempted"
                # The launcher answers within the command timeout, if any, or
                # BUDGET_MS, plus the termination reserve (5.6).
                limit_ms = budget_ms if op.timeout_ms is None else min(budget_ms, op.timeout_ms)
                self.deadline = time.monotonic() + FRAGMENT_S + limit_ms / 1000 + RESERVE_S
            else:
                self.header = "partial"
            await self._send(piece)
        if self.header == "attempted" and op.mode in (p.Mode.EXEC, p.Mode.WRITE):
            await self._send_input()
        await self._wait_until(
            lambda: self.result is not None, self.deadline or time.monotonic(), "RESULT"
        )

    async def _check_binding(self, check: BeforeHeader) -> None:
        """Revalidate the binding after READY, within the phase limit (12.6)."""
        try:
            with anyio.fail_after(PHASE_S):
                await check()
        except TimeoutError:
            raise _HostAbort(
                "binding check before HEADER timed out", "binding", transient=True, timeout=True
            ) from None
        except BindingError as exc:
            reason = f"binding check before HEADER failed: {exc}"
            if exc.fence:
                # A changed binding fences before any effect (12.6).
                await self.core.fence(reason, exc.kind, origin=self)
            raise _HostAbort(reason, exc.kind, transient=exc.retryable and not exc.fence) from exc
        except TransportError as exc:
            reason = f"binding check before HEADER failed: {exc}"
            if exc.kind == "instance_mismatch":
                # A replaced instance fences before any effect (12.6).
                await self.core.fence(reason, "instance_mismatch", origin=self)
            raise _HostAbort(reason, exc.kind, transient=exc.retryable) from exc
        except Exception as exc:
            raise _HostAbort(f"binding check before HEADER failed: {exc}", "binding") from exc

    def _check_deadline(self) -> None:
        if time.monotonic() >= self.deadline:
            raise _HostAbort(
                "no RESULT from the launcher in time", "no_response", transient=True, timeout=True
            )

    async def _send_input(self) -> None:
        data = self.op.data
        data_size = self.core._fragment_size - p.FRAME_HEAD_LEN
        offset = 0
        await self._wait_until(
            lambda: self.started or self.result is not None, self.deadline, "STARTED"
        )
        while self.result is None:
            await anyio.lowlevel.checkpoint()
            self._check_stream()
            if self._done():
                return
            # Input never extends the host deadline (5.6).
            self._check_deadline()
            if offset == len(data):
                self.end_sent = True
                await self._send_control(p.END)
                return
            await self._wait_until(lambda: self.credit > 0 or self._done(), self.deadline, "CREDIT")
            if self._done():
                return
            self._check_deadline()
            n = min(self.credit, data_size, len(data) - offset)
            self.credit -= n
            await self._send_control(p.DATA, data[offset : offset + n])
            offset += n

    async def _cancel_and_drain(self) -> None:
        """Stop the operation and wait for its RESULT within the reserve."""
        if not self.hello_received:
            return
        with anyio.move_on_after(RESERVE_S):
            if self.result is None and self.dead is None and self.write_broken is None:
                try:
                    if self.header == "partial":
                        # The HEADER is incomplete, so nothing can have started;
                        # end of input makes the launcher reject it.
                        with anyio.fail_after(FRAGMENT_S):
                            await self._proc.close_input()
                        self.input_closed = True
                    elif not self.cancel_sent:
                        self.cancel_sent = True
                        await self._send_control(p.CANCEL)
                except Exception as exc:
                    # A failed control write goes straight to the verdict (7.6).
                    log.debug("could not stop the launcher session: %s", exc)
                    return
            # Drain through RESULT even after a violation (8, read cap).
            while self.result is None and self.dead is None and self.integrity is None:
                event = self._changed
                await event.wait()
            await self._after_result()

    async def _after_result(self) -> None:
        """Check the clean end: end of stream, then launcher status 0."""
        if self.result is None:
            return
        with anyio.move_on_after(ACK_S) as scope:
            while not (self.eof or self.dead or self.integrity):
                event = self._changed
                await event.wait()
            if self.integrity is None:
                if self.dead is not None:
                    log.warning(
                        "launcher RESULT arrived but stdout was not acknowledged: %s", self.dead
                    )
                try:
                    self.exit_status = await self._proc.wait()
                except Exception as exc:
                    log.warning(
                        "launcher RESULT arrived but its exit status could not be read: %s: %s",
                        type(exc).__name__,
                        exc,
                    )
                else:
                    if self.exit_status is None and self.dead is None:
                        log.warning("launcher RESULT arrived but its exit status was unavailable")
        if scope.cancelled_caught:
            log.warning(
                "launcher RESULT arrived but the end of the session was not acknowledged in time"
            )

    # --- the verdict ----------------------------------------------------------

    def _inconsistent(self, r: p.Result) -> str | None:
        op = self.op
        if r.op is None:
            if self.bind_sent:
                return "RESULT has no op after a valid BIND"
        elif r.op != op.mode.op:
            return f"RESULT for {r.op} in a {op.mode.op} session"
        if r.status in ("ok", "exited", "signaled", "timeout") and self.header != "attempted":
            return f"{r.status} before the HEADER was sent"
        if r.effects == "none" and self.started:
            # STARTED means the operation began, so nothing can prove it had
            # no effect, and output may already have been observed (5.4).
            return "RESULT claims no effects after STARTED"
        if r.status in ("exited", "signaled") and not self.started:
            return f"{r.status} without STARTED"
        if r.status == "ok" and op.mode in (p.Mode.READ, p.Mode.WRITE) and not self.started:
            return "file success without STARTED"
        if r.status == "ok" and op.mode is p.Mode.WRITE and not self.end_sent:
            return "write success before the input ended"
        if r.status == "timeout" and op.mode is p.Mode.EXEC and op.timeout_ms is None:
            return "command timeout without TIMEOUT_MS"
        if r.probe is not None and self.core.settings.no_new_privs and not r.probe.no_new_privs:
            return "probe reports no_new_privs off"
        return None

    def assess(self) -> _Verdict:
        dispatched = self.header == "attempted"
        r = self.result
        if self.scope.cancelled_caught:
            return _Verdict(
                f"environment fenced: {self.core.fenced}",
                "fenced",
                fence=dispatched and not self._clean(),
            )
        if self.violation is not None:
            return _Verdict(
                f"launcher broke the protocol: {self.violation}", "protocol", fence=True
            )
        if self.integrity is not None:
            return _Verdict(
                f"launcher integrity failure: {self.integrity}", "integrity", fence=True
            )
        if r is None:
            abort = self.abort
            reason = abort.reason if abort else (self.dead or "the session ended without RESULT")
            if dispatched:
                return _Verdict(
                    f"the operation may have started and has no result: {reason}",
                    "session_lost",
                    fence=True,
                )
            if abort is not None and abort.kind == "instance_mismatch":
                return _Verdict(reason, "instance_mismatch", fence=True)
            return _Verdict(
                reason,
                abort.kind if abort else "session_lost",
                retry=bool(abort and abort.transient) or abort is None,
                timeout=bool(abort and abort.timeout),
            )
        problem = self._inconsistent(r)
        if problem is not None:
            return _Verdict(f"launcher RESULT is inconsistent: {problem}", "protocol", fence=True)
        if self.exit_status not in (0, None):
            return _Verdict(
                f"launcher exited with status {self.exit_status} after RESULT",
                "integrity",
                fence=True,
            )
        if r.cleanup is not None and not r.cleanup.verified:
            survivors = "unknown" if r.cleanup.survivors is None else str(r.cleanup.survivors)
            return _Verdict(
                f"containment not verified (survivors: {survivors})",
                "containment_unverified",
                fence=True,
            )
        kind = r.error.kind if r.error is not None else None
        if kind == "instance_mismatch":
            return _Verdict(
                "the launcher rejected the bound instance", "instance_mismatch", fence=True
            )
        abort = self.abort
        if abort is not None and abort.kind == "write_failed" and dispatched:
            # A consistent operation RESULT resolves the ambiguous write when
            # the operation ended on its own. A deadline or cancellation may
            # instead be the undelivered input's doing, so it stays an
            # infrastructure failure, never the operation's outcome (13).
            if r.status in ("timeout", "cancelled"):
                return _Verdict(
                    f"{abort.reason}; the operation then ended with {r.status}", "write_failed"
                )
        elif abort is not None:
            if abort.kind == "instance_mismatch":
                return _Verdict(abort.reason, "instance_mismatch", fence=True)
            retry = abort.transient and r.effects == "none"
            return _Verdict(abort.reason, abort.kind, retry=retry, timeout=abort.timeout)
        if r.status == "cancelled":
            return _Verdict("the launcher cancelled the operation", "launcher_cancelled")
        if kind in ("internal", "deadline") and r.effects == "none":
            return _Verdict(
                f"launcher {kind} failure before any effect", f"launcher_{kind}", retry=True
            )
        if kind in ("badheader", "protocol", "internal", "deadline", "launch_unknown"):
            return _Verdict(f"launcher reported {kind}", f"launcher_{kind}")
        return _Verdict()

    def _clean(self) -> bool:
        r = self.result
        return (
            r is not None and (r.cleanup is None or r.cleanup.verified) and self.violation is None
        )

    def diagnostics(self) -> str:
        text = self.diag.value().decode("utf-8", "replace").strip()
        return f" (launcher: {text[-500:]})" if text else ""


class SandboxCore:
    """Runs operations in one task container over a transport.

    ``lifetime_deadline`` is the claim expiry on the ``time.monotonic()``
    clock. ``limiter`` bounds open sessions across the process (7.8).
    ``before_header`` revalidates the binding after READY (12.6).
    ``on_fence`` starts retirement; a fence waits for it for up to 30 s.
    """

    def __init__(
        self,
        transport: Transport,
        settings: CoreSettings,
        *,
        lifetime_deadline: float,
        limiter: anyio.Semaphore,
        instance: bytes | None = None,
        before_header: BeforeHeader | None = None,
        on_fence: OnFence | None = None,
    ) -> None:
        if not settings.workdir.startswith("/"):
            raise ValueError("workdir must be absolute")
        self._fragment_size = min(transport.max_fragment, DATA_CHUNK + p.FRAME_HEAD_LEN)
        min_fragment = p.MAX_BIND + p.FRAME_HEAD_LEN
        if self._fragment_size < min_fragment:
            raise ConfigurationError(
                f"transport max_fragment must be at least {min_fragment} bytes for BIND"
            )
        self.transport = transport
        self.settings = settings
        self.workdir = fs_bytes(settings.workdir, "workdir")
        self.lifetime_deadline = lifetime_deadline
        self.limiter = limiter
        self.instance = instance
        self.before_header = before_header
        self.on_fence = on_fence
        self.fenced: str | None = None
        self.fenced_kind: str | None = None
        #: Why the environment takes no new operations (sample cleanup).
        self.closed: str | None = None
        self._active: set[_Session] = set()
        self._idle: anyio.Event | None = None

    # --- shared machinery -----------------------------------------------------

    def budget_ms(self, op: _Op, *, after_s: float = 0.0) -> int:
        """BUDGET_MS for an operation dispatched now, or ``after_s`` from now (5.6)."""
        fragments = max(1, math.ceil((op.header_len + 64) / self._fragment_size))
        remaining_s = self.lifetime_deadline - time.monotonic() - after_s
        budget_s = remaining_s - RESERVE_S - FRAGMENT_S * fragments
        if op.file_bytes is not None:
            budget_s = min(budget_s, self.settings.file_timeout_s + math.ceil(op.file_bytes / _MiB))
        # Clamp before flooring, so even an unbounded lifetime stays on the wire.
        return math.floor(min(budget_s * 1000, p.MAX_DURATION_MS))

    def _fits(self, op: _Op, *, after_s: float = 0.0) -> bool:
        """Whether the remaining lifetime admits the operation (5.6, 13)."""
        budget = self.budget_ms(op, after_s=after_s)
        return budget > 0 and (op.timeout_ms is None or op.timeout_ms < budget)

    def _check_lifetime(self, op: _Op, phase: Phase) -> None:
        if self._fits(op):
            return
        if op.timeout_ms is None:
            what = "this operation"
        elif op.timeout_ms >= p.MAX_DURATION_MS:
            what = "a timeout beyond the protocol limit"
        else:
            what = f"a {op.timeout_ms / 1000:g} s timeout"
        raise TransportError(
            f"the remaining sandbox lifetime cannot fit {what}",
            phase=phase,
            kind="lifetime_exceeded",
        )

    async def fence(self, reason: str, kind: str, *, origin: _Session | None = None) -> None:
        """Mark the environment unhealthy, close its other sessions and retire it."""
        if self.fenced is not None:
            return
        self.fenced, self.fenced_kind = reason, kind
        log.error("trialpool environment fenced (%s): %s", kind, reason)
        for session in list(self._active):
            if session is not origin:
                session.scope.cancel()
        if self.on_fence is not None:
            with anyio.CancelScope(shield=True), anyio.move_on_after(RECOVERY_S):
                try:
                    await self.on_fence(kind, reason)
                except Exception:
                    log.exception("retiring the fenced environment failed")

    def _check_fenced(self, phase: Phase) -> None:
        if self.fenced is not None:
            raise TransportError(
                f"sandbox environment unavailable after an infrastructure failure: {self.fenced}",
                phase=phase,
                kind=self.fenced_kind or "fenced",
            )
        if self.closed is not None:
            raise TransportError(
                f"sandbox environment is closed: {self.closed}", phase=phase, kind="closed"
            )

    # --- sessions and draining ------------------------------------------------

    @property
    def active_sessions(self) -> int:
        """Sessions open now, including ones unwinding after a cancellation."""
        return len(self._active)

    def _opened(self, session: _Session) -> None:
        self._active.add(session)

    def _closed_session(self, session: _Session) -> None:
        self._active.discard(session)
        if not self._active and self._idle is not None:
            self._idle.set()

    def close(self, reason: str) -> None:
        """Refuse new operations; sessions already open run to their end."""
        if self.closed is None:
            self.closed = reason

    async def drain(self) -> None:
        """Wait until no session is open. The caller bounds the wait."""
        while self._active:
            if self._idle is None or self._idle.is_set():
                self._idle = anyio.Event()
            await self._idle.wait()

    def _user(self, user: str | None) -> bytes | None:
        if user is None:
            return None
        try:
            raw = fs_bytes(user, "user")
        except ValueError:
            raw = b"\0"
        if not raw or b"\0" in raw or len(raw) > p.MAX_USER:
            raise SandboxUserUnsupportedError(
                f"user {user!r} cannot be represented by this sandbox"
            )
        return raw

    async def _execute(self, op: _Op, phase: Phase) -> tuple[_Session, _Verdict]:
        self._check_fenced(phase)
        if self.instance is None and not op.first_probe:
            raise TransportError(
                "no launcher instance is bound to this environment", phase=phase, kind="unbound"
            )
        # BUDGET_MS never exceeds the wire ceiling, so this rejects a timeout
        # at the ceiling before the HEADER is encoded (5.6).
        self._check_lifetime(op, phase)
        # Validate the request before any session; the size sets the budget.
        op.header_len = len(op.header(self.workdir, p.MAX_DURATION_MS))
        self._check_lifetime(op, phase)
        attempt = 0
        async with self.limiter:
            # Waiting for a slot does not count against the command timeout,
            # but the lifetime must still admit the operation (7.8).
            self._check_lifetime(op, phase)
            while True:
                self._check_fenced(phase)
                session = _Session(self, op)
                await session.run()
                verdict = session.assess()
                if verdict.fence:
                    await self.fence(
                        verdict.failure or "session lost", verdict.kind, origin=session
                    )
                delay = RETRY_BACKOFF_S[attempt] if attempt < len(RETRY_BACKOFF_S) else 0.0
                retry = (
                    verdict.retry
                    and not verdict.fence
                    and attempt < len(RETRY_BACKOFF_S)
                    and (op.timeout_retry or not verdict.timeout)
                    and self._fits(op, after_s=delay)
                )
                if retry:
                    log.info(
                        "retrying trialpool %s after %s: %s",
                        op.mode.op,
                        verdict.kind,
                        verdict.failure,
                    )
                    await anyio.sleep(delay)
                    attempt += 1
                    # Retries stay within the original deadline (13).
                    if self._fits(op):
                        continue
                if verdict.failure is not None:
                    log.warning(
                        "trialpool %s failed (%s): %s%s",
                        op.mode.op,
                        verdict.kind,
                        verdict.failure,
                        session.diagnostics(),
                    )
                return session, verdict

    @staticmethod
    def _failed(session: _Session, verdict: _Verdict, phase: Phase) -> TransportError:
        return TransportError(
            f"sandbox {session.op.mode.op} failed: {verdict.failure}{session.diagnostics()}",
            phase=phase,
            kind=verdict.kind,
            # True only for a failure known to have had no effect (13).
            retryable=verdict.retry and not verdict.fence,
        )

    # --- operations -------------------------------------------------------------

    async def probe(self, user: str | None, *, first: bool = False) -> ProbeReport:
        """Verify ``user`` and WORKDIR as stage 1 would run them (5.6).

        ``first`` permits the initial probe of an unbound environment; the
        caller records the instance after its own binding checks.
        """
        op = _Op(mode=p.Mode.PROBE, user=user, user_bytes=self._user(user), first_probe=first)
        session, verdict = await self._execute(op, "probe")
        r = session.result
        if verdict.failure is not None or r is None:
            raise self._failed(session, verdict, "probe")
        if r.status == "ok" and r.probe is not None and session.hello is not None:
            return ProbeReport(probe=r.probe, instance=session.hello)
        if r.error is None:
            raise self._failed(
                session, _Verdict("probe RESULT has no outcome", "protocol"), "probe"
            )
        if r.error.kind == "usernotsupported":
            raise SandboxUserUnsupportedError(f"user {user!r} is not supported by this sandbox")
        if r.error.kind in ("cwd", "file", "isdir"):
            detail = linux_strerror(r.error.errno) if r.error.errno else r.error.kind
            who = user or "the default user"
            raise ConfigurationError(
                f"working directory {self.settings.workdir} is not usable as {who}: {detail}"
            )
        raise self._failed(
            session, _Verdict(f"probe reported {r.error.kind}", f"launcher_{r.error.kind}"), "probe"
        )

    async def exec(
        self,
        cmd: list[str],
        *,
        input: str | bytes | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 - Inspect's parameter
        timeout_retry: bool = True,
    ) -> ExecResult[str]:
        """Run a command with Inspect's ``exec`` semantics (section 7)."""
        if not cmd:
            raise ValueError("cmd must name a program")
        argv = [fs_bytes(arg, "command argument") for arg in cmd]
        entries = []
        for name, value in (env or {}).items():
            raw = fs_bytes(name, "environment name")
            if not raw or b"=" in raw:
                raise ValueError(f"invalid environment variable name {name!r}")
            entries.append(raw + b"=" + fs_bytes(value, f"environment variable {name}"))
        timeout_ms = None
        if timeout is not None:
            if not timeout > 0:
                raise ValueError(f"timeout must be positive, got {timeout!r}")
            # At or beyond the wire ceiling the value is clamped to it, which
            # _execute rejects as lifetime_exceeded (5.6). The comparison is
            # in seconds, before a huge finite value can overflow to infinity.
            if timeout >= p.MAX_DURATION_MS / 1000:
                timeout_ms = p.MAX_DURATION_MS
            else:
                timeout_ms = min(math.ceil(timeout * 1000), p.MAX_DURATION_MS)
        if input is None:
            stdin = b""
        elif isinstance(input, str):
            stdin = input.encode("utf-8")
        else:
            stdin = bytes(input)
        op = _Op(
            mode=p.Mode.EXEC,
            user=user,
            user_bytes=self._user(user),
            argv=argv,
            env=entries,
            cwd=None if cwd is None else fs_bytes(cwd, "cwd"),
            timeout_ms=timeout_ms,
            data=stdin,
            output_limit=SandboxEnvironmentLimits.MAX_EXEC_OUTPUT_SIZE,
            timeout_retry=timeout_retry,
        )
        session, verdict = await self._execute(op, "exec")
        r = session.result
        if verdict.failure is not None or r is None:
            raise self._failed(session, verdict, "exec")
        for stream, tail in (("stdout", session.stdout), ("stderr", session.stderr)):
            if tail.dropped:
                log.info(
                    "exec %s exceeded the output limit; kept the last %d bytes", stream, tail.limit
                )
        stdout = session.stdout.value().decode("utf-8", "replace")
        stderr = session.stderr.value().decode("utf-8", "replace")
        if r.status == "exited" and r.exit_code is not None:
            return ExecResult(r.exit_code == 0, r.exit_code, stdout, stderr)
        if r.status == "signaled" and r.signal is not None:
            return ExecResult(False, 128 + r.signal, stdout, stderr)
        if r.status == "timeout":
            raise SandboxTimeoutError(
                f"Command timed out after {timeout} seconds",
                truncated_output=(stdout + stderr) or None,
                reason="command",
            )
        if r.error is None:
            raise self._failed(
                session, _Verdict(f"unexpected {r.status} RESULT", "protocol"), "exec"
            )
        return self._exec_error(r.error, cmd[0], cwd, user, session, verdict)

    def _exec_error(
        self,
        error: p.ErrorInfo,
        program: str,
        cwd: str | None,
        user: str | None,
        session: _Session,
        verdict: _Verdict,
    ) -> ExecResult[str]:
        code = error.errno
        reason = linux_strerror(code) if code else "unknown error"
        directory = cwd if cwd is not None else self.settings.workdir
        match error.kind:
            case "usernotsupported":
                raise SandboxUserUnsupportedError(f"user {user!r} is not supported by this sandbox")
            case "cwd" if code in (_LINUX_EACCES, _LINUX_EPERM):
                raise os_error(code, directory)
            case "cwd":
                status = 127 if code in (_LINUX_ENOENT, _LINUX_ENOTDIR) else 126
                return ExecResult(
                    False,
                    status,
                    "",
                    f"trialpool: cannot change directory to {directory}: {reason}\n",
                )
            case "notfound":
                return ExecResult(False, 127, "", f"trialpool: {program}: command not found\n")
            case "noexec":
                raise os_error(code if code else _LINUX_EACCES, program)
            case "exec":
                return ExecResult(
                    False, 126, "", f"trialpool: cannot execute {program}: {reason}\n"
                )
        raise self._failed(
            session, _Verdict(f"launcher reported {error.kind}", f"launcher_{error.kind}"), "exec"
        )

    async def read_file(self, file: str, *, text: bool, user: str | None) -> str | bytes:
        """Read a file with Inspect's ``read_file`` semantics (section 8)."""
        limit = SandboxEnvironmentLimits.MAX_READ_FILE_SIZE
        limit_str = SandboxEnvironmentLimits.MAX_READ_FILE_SIZE_STR
        op = _Op(
            mode=p.Mode.READ,
            user=user,
            user_bytes=self._user(user),
            path=fs_bytes(file, "file"),
            limit=limit,
            file_bytes=limit,
        )
        session, verdict = await self._execute(op, "file")
        r = session.result
        if verdict.failure is not None or r is None:
            raise self._failed(session, verdict, "file")
        if r.status == "ok":
            data = bytes(session.data)
            return data.decode("utf-8") if text else data
        if r.status == "timeout":
            raise TimeoutError(f"reading {file} did not finish within its time budget")
        if r.error is None:
            raise self._failed(
                session, _Verdict(f"unexpected {r.status} RESULT", "protocol"), "file"
            )
        if r.error.kind == "toolarge":
            raise OutputLimitExceededError(limit_str, None)
        raise self._file_error(r.error, file, user, session)

    async def write_file(self, file: str, contents: str | bytes, *, user: str | None) -> None:
        """Write a file with Inspect's ``write_file`` semantics (section 8)."""
        data = contents.encode("utf-8") if isinstance(contents, str) else bytes(contents)
        op = _Op(
            mode=p.Mode.WRITE,
            user=user,
            user_bytes=self._user(user),
            path=fs_bytes(file, "file"),
            data=data,
            file_bytes=len(data),
        )
        session, verdict = await self._execute(op, "file")
        r = session.result
        if verdict.failure is not None or r is None:
            raise self._failed(session, verdict, "file")
        if r.status == "ok":
            return
        if r.status == "timeout":
            raise TimeoutError(f"writing {file} did not finish within its time budget")
        if r.error is None:
            raise self._failed(
                session, _Verdict(f"unexpected {r.status} RESULT", "protocol"), "file"
            )
        raise self._file_error(r.error, file, user, session)

    def _file_error(
        self, error: p.ErrorInfo, file: str, user: str | None, session: _Session
    ) -> Exception:
        if error.kind == "usernotsupported":
            return SandboxUserUnsupportedError(f"user {user!r} is not supported by this sandbox")
        if error.kind == "isdir":
            return IsADirectoryError(_errno.EISDIR, linux_strerror(_LINUX_EISDIR), file)
        if error.kind == "file":
            if error.errno is None:
                return OSError(f"file operation on {file!r} failed")
            return os_error(error.errno, file)
        return self._failed(
            session, _Verdict(f"launcher reported {error.kind}", f"launcher_{error.kind}"), "file"
        )


_LINUX_EPERM: Final = 1
_LINUX_ENOENT: Final = 2
_LINUX_EACCES: Final = 13
_LINUX_ENOTDIR: Final = 20
_LINUX_EISDIR: Final = 21
