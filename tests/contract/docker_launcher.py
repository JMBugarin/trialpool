"""A docker-exec transport and a SandboxEnvironment for launcher contract tests.

The container starts ``[launcher, "boot", "--", ...]`` as PID 1, exactly as
the Trialpool template does, with the launcher and the pod UID file added
before start. ``docker exec -i <container> <launcher> serve`` is the
transport. Every operation runs through ``trialpool.core.SandboxCore``, the
same code the Kubernetes transports use.
"""

from __future__ import annotations

import io
import os
import shutil
import subprocess
import tarfile
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, overload

import anyio
import anyio.abc
from inspect_ai.util import ExecResult, SandboxEnvironment

from trialpool.core import CoreSettings, SandboxCore
from trialpool.transport.base import LauncherProcess, Transport, TransportStartError

LAUNCHER_PATH = "/.trialpool/launcher"
CONTAINER_NAME = "task"
REPO = Path(__file__).resolve().parents[2]

# Upstream Inspect's self-check images, pinned (tests/tools in inspect_ai 0.3.295).
DEBIAN = (
    "python:3.12-bookworm@sha256:d1f53c761efb83cc3c238a8ee02e85384c7482f2b282fcbc817e5a38e3d55cd7"
)
ALPINE = "alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f"
PAUSE = (
    "registry.k8s.io/pause:3.10"
    "@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"
)
#: This pytest process's containers carry this label as well, so its cleanup
#: never removes containers that a concurrent run owns.
RUN_LABEL = f"trialpool-contract-run={uuid.uuid4().hex}"
# The same account setup as upstream's non-root Dockerfiles.
DEBIAN_NONROOT_STEP = "RUN useradd --create-home --uid 1111 nonroot"
ALPINE_NONROOT_STEP = "RUN adduser -u 1111 --disabled-password nonroot"


def docker_cli() -> str:
    path = shutil.which("docker")
    if path is None:
        raise RuntimeError("the docker CLI is not installed")
    return path


def docker(
    *args: str, input: bytes | None = None, check: bool = True, merge_stderr: bool = False
) -> str:
    """Run the docker CLI on the current context and return stdout."""
    proc = subprocess.run(  # noqa: S603 - fixed program, test-controlled arguments
        [docker_cli(), *args], input=input, capture_output=True, check=False, timeout=600
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"docker {' '.join(args[:3])} failed ({proc.returncode}): "
            f"{proc.stderr.decode(errors='replace').strip()}"
        )
    out = proc.stdout + (proc.stderr if merge_stderr else b"")
    return out.decode(errors="replace")


def docker_arch() -> str:
    arch = docker("info", "--format", "{{.Architecture}}").strip()
    return {"aarch64": "arm64", "arm64": "arm64", "x86_64": "amd64", "amd64": "amd64"}[arch]


def build_launcher(out_dir: Path) -> Path:
    """Return the launcher binary for the docker host's architecture.

    ``TRIALPOOL_LAUNCHER_BINARY`` selects a prebuilt one; otherwise the local
    Go toolchain cross-compiles it.
    """
    prebuilt = os.environ.get("TRIALPOOL_LAUNCHER_BINARY")
    if prebuilt:
        return Path(prebuilt)
    go = shutil.which("go")
    if go is None:
        raise RuntimeError("set TRIALPOOL_LAUNCHER_BINARY or install Go to build the launcher")
    out = out_dir / "launcher"
    env = {**os.environ, "CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": docker_arch()}
    subprocess.run(  # noqa: S603
        [go, "build", "-trimpath", "-o", str(out), "./cmd/launcher"],
        cwd=REPO / "launcher",
        env=env,
        check=True,
        timeout=600,
    )
    return out


def build_image(tag: str, base: str, step: str) -> str:
    """Build ``FROM base`` plus one step, as upstream's test Dockerfiles do."""
    dockerfile = f"FROM {base}\n{step}\n".encode()
    docker("build", "-q", "-t", tag, "-", input=dockerfile)
    return tag


def _bootstrap_tar(launcher: Path, pod_uid: str) -> bytes:
    """The launcher mount and the Downward API pod UID file, as one tar."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:

        def add(name: str, mode: int, data: bytes | None) -> None:
            info = tarfile.TarInfo(name)
            info.mode = mode
            info.mtime = int(time.time())
            if data is None:
                info.type = tarfile.DIRTYPE
                tar.addfile(info)
            else:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))

        add(".trialpool", 0o755, None)
        add(".trialpool/launcher", 0o555, launcher.read_bytes())
        add(".trialpool-meta", 0o755, None)
        add(".trialpool-meta/uid", 0o444, pod_uid.encode())
    return buf.getvalue()


@dataclass
class LauncherContainer:
    """A container whose PID 1 is ``launcher boot``."""

    name: str
    image: str
    pod_uid: str

    @classmethod
    def start(
        cls,
        image: str,
        launcher: Path,
        *,
        program: Sequence[str] = (),
        user: str | None = None,
        name: str | None = None,
        pod_uid: str | None = None,
        env: Mapping[str, str] | None = None,
        group_add: Sequence[str] = (),
    ) -> LauncherContainer:
        """Create and start the container; ``name`` and ``pod_uid`` recreate one.

        ``env`` adds launcher settings; ``group_add`` stands in for the Pod's
        ``supplementalGroups`` and ``fsGroup``.
        """
        name = name or f"tpc-{uuid.uuid4().hex[:12]}"
        pod_uid = pod_uid or str(uuid.uuid4())
        args = ["create", "--name", name, "--network", "none"]
        args += ["--label", "trialpool-contract=1", "--label", RUN_LABEL]
        args += ["-e", f"TRIALPOOL_CONTAINER_NAME={CONTAINER_NAME}"]
        for key, value in (env or {}).items():
            args += ["-e", f"{key}={value}"]
        for group in group_add:
            args += ["--group-add", group]
        runtime = os.environ.get("TRIALPOOL_CONTRACT_RUNTIME")
        if runtime:
            args += ["--runtime", runtime]
        if user is not None:
            args += ["--user", user]
        args += ["--entrypoint", LAUNCHER_PATH, image, "boot", "--", *program]
        docker(*args)
        container = cls(name=name, image=image, pod_uid=pod_uid)
        try:
            docker("cp", "-", f"{name}:/", input=_bootstrap_tar(launcher, pod_uid))
            docker("start", name)
        except Exception:
            container.remove()
            raise
        return container

    def restart(self) -> None:
        docker("restart", "-t", "1", self.name)

    def remove(self) -> None:
        docker("rm", "-f", self.name, check=False)

    def running(self) -> bool:
        return (
            docker("inspect", "-f", "{{.State.Running}}", self.name, check=False).strip() == "true"
        )


class _DockerProcess(LauncherProcess):
    def __init__(self, proc: anyio.abc.Process) -> None:
        self._proc = proc

    async def send(self, data: bytes) -> None:
        assert self._proc.stdin is not None
        await self._proc.stdin.send(data)

    async def close_input(self) -> None:
        assert self._proc.stdin is not None
        await self._proc.stdin.aclose()

    async def _receive(self, stream: anyio.abc.ByteReceiveStream | None) -> bytes:
        assert stream is not None
        try:
            return await stream.receive(65536)
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            return b""

    async def receive(self) -> bytes:
        return await self._receive(self._proc.stdout)

    async def receive_stderr(self) -> bytes:
        return await self._receive(self._proc.stderr)

    async def wait(self) -> int | None:
        return await self._proc.wait()

    async def abort(self) -> None:
        with anyio.CancelScope(shield=True):
            if self._proc.returncode is None:
                self._proc.kill()
            with anyio.move_on_after(5):
                await self._proc.wait()
            with anyio.move_on_after(5):
                await self._proc.aclose()


class DockerExecTransport(Transport):
    """``docker exec -i <container> <launcher> serve``: pipes, no TTY, no caller data."""

    def __init__(self, container: str) -> None:
        self.container = container
        self.sessions = 0

    async def start(self) -> LauncherProcess:
        self.sessions += 1
        try:
            proc = await anyio.open_process(
                [docker_cli(), "exec", "-i", self.container, LAUNCHER_PATH, "serve"]
            )
        except OSError as exc:
            raise TransportStartError(str(exc)) from exc
        return _DockerProcess(proc)


class ContractSandbox(SandboxEnvironment):
    """The Inspect surface over ``SandboxCore`` with a configured default user."""

    def __init__(self, core: SandboxCore, default_user: str | None) -> None:
        super().__init__()
        self.core = core
        self.default_user = default_user

    def _user(self, user: str | None) -> str | None:
        return self.default_user if user is None else user

    async def exec(
        self,
        cmd: list[str],
        input: str | bytes | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        timeout: int | None = None,  # noqa: ASYNC109
        timeout_retry: bool = True,
        concurrency: bool = True,
    ) -> ExecResult[str]:
        return await self.core.exec(
            cmd,
            input=input,
            cwd=cwd,
            env=env,
            user=self._user(user),
            timeout=timeout,
            timeout_retry=timeout_retry,
        )

    async def write_file(
        self, file: str, contents: str | bytes, *, user: str | None = None
    ) -> None:
        await self.core.write_file(file, contents, user=self._user(user))

    @overload
    async def read_file(
        self, file: str, text: Literal[True] = True, *, user: str | None = None
    ) -> str: ...

    @overload
    async def read_file(
        self, file: str, text: Literal[False], *, user: str | None = None
    ) -> bytes: ...

    async def read_file(
        self, file: str, text: bool = True, *, user: str | None = None
    ) -> str | bytes:
        return await self.core.read_file(file, text=text, user=self._user(user))

    @classmethod
    async def sample_cleanup(
        cls,
        task_name: str,
        config: Any,
        environments: dict[str, SandboxEnvironment],
        interrupted: bool,
    ) -> None:
        return None


async def open_sandbox(
    container: LauncherContainer,
    *,
    default_user: str | None,
    workdir: str,
    lifetime_s: float = 3600,
    limiter: anyio.Semaphore | None = None,
) -> ContractSandbox:
    """Bind a sandbox to the container with the initial probe (DESIGN.md, 12.6)."""
    fenced: list[tuple[str, str]] = []

    async def on_fence(kind: str, reason: str) -> None:
        fenced.append((kind, reason))

    core = SandboxCore(
        DockerExecTransport(container.name),
        CoreSettings(workdir=workdir, connect_timeout_s=30),
        lifetime_deadline=time.monotonic() + lifetime_s,
        limiter=limiter or anyio.Semaphore(64),
        on_fence=on_fence,
    )
    core.fence_log = fenced  # type: ignore[attr-defined]
    report = await core.probe(default_user, first=True)
    core.instance = report.instance
    return ContractSandbox(core, default_user)
