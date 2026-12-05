"""Session-core behaviour against the real launcher: fencing, cancellation,
containment and retries (DESIGN.md, sections 5.5, 7.5, 7.6, 12.6 and 13)."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import anyio
import pytest
from inspect_ai.util import SandboxTimeoutError
from inspect_ai.util._sandbox.limits import override_max_exec_output_size

from tests.contract.docker_launcher import (
    DEBIAN,
    ContractSandbox,
    DockerExecTransport,
    LauncherContainer,
    docker,
    open_sandbox,
)
from trialpool import protocol as p
from trialpool.errors import TransportError
from trialpool.transport.base import LauncherProcess, TransportStartError


@pytest.fixture
def container(launcher_binary: Path) -> Iterator[LauncherContainer]:
    c = LauncherContainer.start(DEBIAN, launcher_binary)
    try:
        yield c
    finally:
        c.remove()


@pytest.fixture
async def env(container: LauncherContainer) -> ContractSandbox:
    return await open_sandbox(container, default_user=None, workdir="/")


async def survivors(env: ContractSandbox, marker: str) -> str:
    result = await env.exec(["sh", "-c", f"ps -eo pid,args | grep -F '{marker}' | grep -v grep"])
    return result.stdout.strip()


async def test_new_incarnation_fences_before_effects(
    env: ContractSandbox, container: LauncherContainer, launcher_binary: Path
) -> None:
    """A restart with a fresh writable layer, as the kubelet does, under the
    same Pod UID and container name: only the boot nonce differs."""
    assert (await env.exec(["true"])).success
    container.remove()
    LauncherContainer.start(DEBIAN, launcher_binary, name=container.name, pod_uid=container.pod_uid)
    with pytest.raises(TransportError) as info:
        await env.exec(["touch", "/after-restart"])
    assert info.value.kind == "instance_mismatch"
    assert env.core.fenced is not None
    assert env.core.fence_log[0][0] == "instance_mismatch"  # type: ignore[attr-defined]
    assert (
        docker("exec", container.name, "ls", "/", check=False).split().count("after-restart") == 0
    )
    with pytest.raises(TransportError):
        await env.read_file("/etc/hostname")


async def test_restart_never_reaches_the_old_binding(
    env: ContractSandbox, container: LauncherContainer
) -> None:
    """Docker's restart keeps the writable layer. Under runc that keeps the
    old record, which boot refuses, so the container stays down. gVisor keeps
    root changes in its own overlay and drops them, so boot starts a new
    instance, which the host fences before BIND. Neither reaches a command."""
    container.restart()
    with pytest.raises(TransportError) as info:
        await env.exec(["true"])
    if container.running():
        assert info.value.kind == "instance_mismatch"
        assert env.core.fenced is not None
    else:
        assert info.value.kind == "session_lost"
        assert env.core.fenced is None
        assert "launcher boot:" in docker("logs", container.name, merge_stderr=True)


async def test_caller_cancellation_contains_the_command(env: ContractSandbox) -> None:
    marker = f"cancel-{time.monotonic_ns()}"
    with anyio.move_on_after(1.5) as scope:
        await env.exec(["sh", "-c", f"sleep 300 & sleep 301 # {marker}; :"])
    assert scope.cancelled_caught
    assert env.core.fenced is None
    assert await survivors(env, marker) == ""


async def test_timeout_escalates_to_kill(env: ContractSandbox) -> None:
    marker = f"ignore-term-{time.monotonic_ns()}"
    start = time.monotonic()
    with pytest.raises(SandboxTimeoutError):
        await env.exec(["sh", "-c", f"trap '' TERM; sleep 300 # {marker}; :"], timeout=1)
    assert time.monotonic() - start < 15
    assert env.core.fenced is None
    assert await survivors(env, marker) == ""


async def test_concurrent_sessions(env: ContractSandbox) -> None:
    results: list[str] = []

    async def one(i: int) -> None:
        r = await env.exec(["sh", "-c", f"head -c 200000 /dev/zero | wc -c; echo {i}"])
        results.append(r.stdout.split()[-1])

    async with anyio.create_task_group() as tg:
        for i in range(24):
            tg.start_soon(one, i)
    assert sorted(results, key=int) == [str(i) for i in range(24)]


async def test_output_keeps_the_tail(env: ContractSandbox) -> None:
    with override_max_exec_output_size(1024):
        r = await env.exec(["sh", "-c", "seq 1 5000; seq 1 3000 >&2"])
    assert r.success
    assert len(r.stdout.encode()) == 1024
    assert r.stdout.endswith("4999\n5000\n")
    assert len(r.stderr.encode()) == 1024
    assert r.stderr.endswith("3000\n")


async def test_binary_output_decodes_with_replacement(env: ContractSandbox) -> None:
    r = await env.exec(["printf", "a\\377b"])
    assert r.stdout == "a�b"


async def test_lifetime_rejects_an_impossible_timeout(container: LauncherContainer) -> None:
    sandbox = await open_sandbox(container, default_user=None, workdir="/", lifetime_s=60)
    with pytest.raises(TransportError) as info:
        await sandbox.exec(["true"], timeout=3600)
    assert info.value.kind == "lifetime_exceeded"
    assert sandbox.core.fenced is None
    assert (await sandbox.exec(["true"], timeout=5)).success


class _FailFirstStart(DockerExecTransport):
    async def start(self) -> LauncherProcess:
        if self.sessions == 0:
            self.sessions += 1
            raise TransportStartError("simulated connection refusal")
        return await super().start()


async def test_retries_a_definitely_undispatched_failure(env: ContractSandbox) -> None:
    transport = _FailFirstStart(env.core.transport.container)  # type: ignore[attr-defined]
    env.core.transport = transport
    assert (await env.exec(["true"])).success
    assert transport.sessions == 2


class _LoseOutputAfterHeader(LauncherProcess):
    """Simulates losing the response stream once the HEADER has gone out."""

    def __init__(self, inner: LauncherProcess) -> None:
        self.inner = inner
        self.header_sent = False
        self.lost = anyio.Event()

    async def send(self, data: bytes) -> None:
        await self.inner.send(data)
        if data[:1] == bytes([p.HEADER]):
            self.header_sent = True

    async def close_input(self) -> None:
        await self.inner.close_input()

    async def receive(self) -> bytes:
        if self.header_sent:
            return b""
        return await self.inner.receive()

    async def receive_stderr(self) -> bytes:
        return await self.inner.receive_stderr()

    async def wait(self) -> int | None:
        return await self.inner.wait()

    async def abort(self) -> None:
        await self.inner.abort()


class _LossyTransport(DockerExecTransport):
    async def start(self) -> LauncherProcess:
        return _LoseOutputAfterHeader(await super().start())


async def test_lost_session_after_dispatch_fences(env: ContractSandbox) -> None:
    env.core.transport = _LossyTransport(env.core.transport.container)  # type: ignore[attr-defined]
    marker = f"lost-{time.monotonic_ns()}"
    with pytest.raises(TransportError) as info:
        await env.exec(["sh", "-c", f"sleep 300 # {marker}; :"])
    assert info.value.kind == "session_lost"
    assert env.core.fenced is not None
    assert env.core.fence_log[0][0] == "session_lost"  # type: ignore[attr-defined]
