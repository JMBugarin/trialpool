"""Inspect's conformance suite, unchanged, against the launcher (DESIGN.md, 17).

The configurations mirror upstream's runner
(inspect_ai tests/tools/test_sandbox_docker_and_local.py at 0.3.295): Debian
as root, a Debian root container whose default user is ``nonroot``, and the
same on Alpine. Only upstream's root-dependent xfail and skip apply.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest
import pytest_asyncio
from inspect_ai.util._sandbox.self_check import *  # noqa: F403

from tests.contract.docker_launcher import (
    ALPINE,
    ALPINE_NONROOT_STEP,
    DEBIAN,
    DEBIAN_NONROOT_STEP,
    ContractSandbox,
    LauncherContainer,
    build_image,
    open_sandbox,
)

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass
class Config:
    id: str
    image: str
    nonroot_step: str | None
    default_user: str | None
    workdir: str
    xfails: dict[str, str] = field(default_factory=dict)
    skips: dict[str, str] = field(default_factory=dict)


CONFIGS = [
    Config(
        id="debian-root",
        image=DEBIAN,
        nonroot_step=None,
        default_user=None,
        workdir="/",
        # Upstream's docker-root entries, for the same reason.
        xfails={
            "test_write_text_file_without_permissions": "root can overwrite a read-only file",
            "test_write_binary_file_without_permissions": "root can overwrite a read-only file",
        },
        skips={"test_read_file_not_allowed": "root can read files without read bits"},
    ),
    Config(
        id="debian-nonroot-default",
        image=DEBIAN,
        nonroot_step=DEBIAN_NONROOT_STEP,
        default_user="nonroot",
        workdir="/home/nonroot",
    ),
    Config(
        id="alpine-nonroot-default",
        image=ALPINE,
        nonroot_step=ALPINE_NONROOT_STEP,
        default_user="nonroot",
        workdir="/home/nonroot",
    ),
]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=CONFIGS, ids=lambda c: c.id)
async def _config_and_env(
    request: pytest.FixtureRequest, launcher_binary: Path
) -> AsyncIterator[tuple[Config, ContractSandbox]]:
    cfg: Config = request.param
    image = cfg.image
    if cfg.nonroot_step is not None:
        image = build_image(f"trialpool-contract-{cfg.id}", cfg.image, cfg.nonroot_step)
    container = LauncherContainer.start(image, launcher_binary)
    try:
        env = await open_sandbox(container, default_user=cfg.default_user, workdir=cfg.workdir)
        yield cfg, env
        assert env.core.fenced is None, env.core.fenced
    finally:
        container.remove()


@pytest.fixture
def sandbox_env(
    request: pytest.FixtureRequest, _config_and_env: tuple[Config, ContractSandbox]
) -> ContractSandbox:
    cfg, env = _config_and_env
    name = request.node.originalname
    if name in cfg.skips:
        pytest.skip(cfg.skips[name])
    if name in cfg.xfails:
        request.node.add_marker(pytest.mark.xfail(reason=cfg.xfails[name], strict=True))
    return env
