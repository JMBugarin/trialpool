"""Group sets match Docker's (DESIGN.md, 6).

``docker exec -u USER`` gives the account's passwd GID, its ``/etc/group``
memberships and the container's ``--group-add`` groups. Kubernetes adds the
Pod's ``supplementalGroups`` and ``fsGroup`` the same way, and the trusted
template lists those in ``TRIALPOOL_EXTRA_GIDS``. Upstream's non-root
accounts have a primary group with no member line.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from inspect_ai.util import SandboxUserUnsupportedError

from tests.contract.docker_launcher import (
    ALPINE,
    ALPINE_NONROOT_STEP,
    DEBIAN,
    DEBIAN_NONROOT_STEP,
    LauncherContainer,
    build_image,
    docker,
    open_sandbox,
)

POD_GROUPS = ("1500", "2000")
IMAGES = {
    "debian": (DEBIAN, DEBIAN_NONROOT_STEP),
    "alpine": (ALPINE, ALPINE_NONROOT_STEP),
}


@pytest.fixture(scope="module", params=sorted(IMAGES))
def image(request: pytest.FixtureRequest) -> str:
    base, step = IMAGES[request.param]
    # The same tag as the self-check configuration, so the build is shared.
    return build_image(f"trialpool-contract-{request.param}-nonroot-default", base, step)


def start(image: str, launcher: Path, user: str | None = None) -> LauncherContainer:
    env = {"TRIALPOOL_EXTRA_GIDS": ",".join(POD_GROUPS)}
    if user is not None:
        # A natively non-root container keeps its instance record in a
        # root-layer directory that account can create (DESIGN.md, 4). Not
        # /tmp: gVisor mounts its own tmpfs there, and boot refuses a mount.
        env["TRIALPOOL_INSTANCE_DIR"] = "/home/nonroot/.trialpool-instance"
    return LauncherContainer.start(image, launcher, user=user, env=env, group_add=POD_GROUPS)


@pytest.fixture
def root_started(image: str, launcher_binary: Path) -> Iterator[LauncherContainer]:
    container = start(image, launcher_binary)
    try:
        yield container
    finally:
        container.remove()


@pytest.fixture
def nonroot_started(image: str, launcher_binary: Path) -> Iterator[LauncherContainer]:
    container = start(image, launcher_binary, user="nonroot")
    try:
        yield container
    finally:
        container.remove()


def docker_groups(container: LauncherContainer, user: str | None) -> list[int]:
    args = ["exec", *(["-u", user] if user is not None else []), container.name, "id", "-G"]
    return sorted(int(g) for g in docker(*args).split())


def ids(text: str) -> list[int]:
    return sorted(int(g) for g in text.split())


def test_primary_group_without_member_line(root_started: LauncherContainer) -> None:
    line = docker("exec", root_started.name, "grep", "^nonroot:", "/etc/group").strip()
    assert line.endswith(":"), line


async def test_root_started_matches_docker_exec(root_started: LauncherContainer) -> None:
    sandbox = await open_sandbox(root_started, default_user=None, workdir="/")
    for user in (None, "root", "nonroot", "1111"):
        want = docker_groups(root_started, user)
        report = await sandbox.core.probe(user)
        assert sorted(report.probe.groups) == want, user
        result = await sandbox.core.exec(["id", "-G"], user=user)
        assert result.success, result.stderr
        assert ids(result.stdout) == want, user
    assert docker_groups(root_started, "nonroot") == [1111, 1500, 2000]
    assert sandbox.core.fenced is None


async def test_native_non_root_account_as_itself(nonroot_started: LauncherContainer) -> None:
    sandbox = await open_sandbox(nonroot_started, default_user="nonroot", workdir="/home/nonroot")
    want = docker_groups(nonroot_started, "nonroot")
    assert want == [1111, 1500, 2000]
    assert docker_groups(nonroot_started, None) == want
    for user in (None, "nonroot", "1111"):
        report = await sandbox.core.probe(user)
        assert (report.probe.uid, sorted(report.probe.groups)) == (1111, want), user
        result = await sandbox.core.exec(["id", "-G"], user=user)
        assert result.success, result.stderr
        assert ids(result.stdout) == want, user
    # Another account needs authority a non-root launcher does not have.
    for user in ("root", "0"):
        with pytest.raises(SandboxUserUnsupportedError):
            await sandbox.core.exec(["id"], user=user)
    assert sandbox.core.fenced is None
