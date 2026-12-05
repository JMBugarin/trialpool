"""The shell-free subset on a runnable image with no shell or passwd (DESIGN.md, 17).

registry.k8s.io/pause holds one static binary. Its own entrypoint runs under
``launcher boot``; nothing in the image is changed.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from inspect_ai.util import (
    OutputLimitExceededError,
    SandboxTimeoutError,
    SandboxUserUnsupportedError,
)
from inspect_ai.util._sandbox.limits import override_max_read_file_size

from tests.contract.docker_launcher import PAUSE, ContractSandbox, LauncherContainer, open_sandbox

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env(launcher_binary: Path) -> AsyncIterator[ContractSandbox]:
    # The image's USER (65535) cannot create the instance record in the root
    # layer, so the container starts as root, as a hardened template does.
    container = LauncherContainer.start(PAUSE, launcher_binary, program=["/pause"], user="0:0")
    try:
        sandbox = await open_sandbox(container, default_user=None, workdir="/")
        yield sandbox
        assert sandbox.core.fenced is None, sandbox.core.fenced
    finally:
        container.remove()


async def test_runs_the_image_program(env: ContractSandbox) -> None:
    result = await env.exec(["/pause", "-v"])
    assert result.success, result
    assert result.stdout.startswith("pause.c v3.10")


async def test_missing_program(env: ContractSandbox) -> None:
    result = await env.exec(["no-such-program"])
    assert (result.returncode, result.success) == (127, False)
    assert "no-such-program" in result.stderr
    result = await env.exec(["/no/such/program"])
    assert result.returncode == 127


async def test_missing_cwd(env: ContractSandbox) -> None:
    result = await env.exec(["/pause", "-v"], cwd="/no-such-dir")
    assert result.returncode == 127
    assert "/no-such-dir" in result.stderr


async def test_command_timeout_is_contained(env: ContractSandbox) -> None:
    with pytest.raises(SandboxTimeoutError) as info:
        await env.exec(["/pause"], timeout=1)
    assert info.value.reason == "command"


async def test_files_and_noexec(env: ContractSandbox) -> None:
    await env.write_file("/data/f.bin", b"\x00\xff payload")
    assert await env.read_file("/data/f.bin", text=False) == b"\x00\xff payload"
    # Relative paths resolve against WORKDIR (/).
    assert await env.read_file("data/f.bin", text=False) == b"\x00\xff payload"
    with pytest.raises(FileNotFoundError, match="missing"):
        await env.read_file("/data/missing")
    with pytest.raises(IsADirectoryError):
        await env.read_file("/data")
    with pytest.raises(NotADirectoryError):
        await env.write_file("/data/f.bin/x", "x")
    with pytest.raises(PermissionError):
        await env.exec(["/data/f.bin"])
    with override_max_read_file_size(4), pytest.raises(OutputLimitExceededError):
        await env.read_file("/data/f.bin", text=False)


@pytest.mark.parametrize("user", ["nobody", "0", "65535"])
async def test_users_without_passwd_are_unsupported(env: ContractSandbox, user: str) -> None:
    with pytest.raises(SandboxUserUnsupportedError):
        await env.exec(["/pause", "-v"], user=user)
    with pytest.raises(SandboxUserUnsupportedError):
        await env.read_file("/data/f.bin", user=user)
    with pytest.raises(SandboxUserUnsupportedError):
        await env.write_file("/data/u", "x", user=user)
    with pytest.raises(SandboxUserUnsupportedError):
        await env.core.probe(user)
