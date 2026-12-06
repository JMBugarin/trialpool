"""A scripted launcher for host-side tests (DESIGN.md, section 5).

Each test scripts the launcher side of TPL/1 frame by frame through
:class:`FakeTransport`, so every failure path the real launcher should never
take can be exercised too.
"""

from __future__ import annotations

import asyncio
import json
import math
import struct
import time
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

import anyio

from trialpool import protocol as p
from trialpool.core import CoreSettings, SandboxCore
from trialpool.transport.base import LauncherProcess, Transport, TransportStartError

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
