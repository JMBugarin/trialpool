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


SETUP_SHARED = (
    "mkdir -m 0770 /srv/team && chgrp 2000 /srv/team"
    " && printf shared > /srv/shared && chgrp 1500 /srv/shared && chmod 0640 /srv/shared"
    " && printf private > /srv/private && chgrp 3000 /srv/private && chmod 0640 /srv/private"
)


async def check_group_file_access(container: LauncherContainer, user: str | None) -> None:
    """File access through Pod-level groups matches ``docker exec -u``."""
    docker("exec", "-u", "0", container.name, "sh", "-c", SETUP_SHARED)
    exec_user = ["-u", user] if user is not None else []
    assert docker("exec", *exec_user, container.name, "cat", "/srv/shared") == "shared"
    denied = docker("exec", *exec_user, container.name, "cat", "/srv/private", check=False)
    assert denied == ""
    core = (await open_sandbox(container, default_user=None, workdir="/")).core
    assert await core.read_file("/srv/shared", text=True, user=user) == "shared"
    with pytest.raises(PermissionError):
        await core.read_file("/srv/private", text=True, user=user)
    await core.write_file("/srv/team/new", "made", user=user)
    owner = docker("exec", container.name, "stat", "-c", "%u", "/srv/team/new").strip()
    assert owner == "1111"
    assert core.fenced is None


async def test_files_use_pod_groups_as_an_explicit_user(root_started: LauncherContainer) -> None:
    await check_group_file_access(root_started, "nonroot")


async def test_files_use_pod_groups_as_the_native_user(nonroot_started: LauncherContainer) -> None:
    await check_group_file_access(nonroot_started, None)
