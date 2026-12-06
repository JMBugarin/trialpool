"""Inspect's conformance suite, unchanged, over the pod-exec transport (DESIGN.md, 17).

The configurations mirror upstream's runner, as in ``tests/contract``:
Debian as root, and Debian and Alpine root containers whose default user is
``nonroot``. Only upstream's root-dependent xfail and skip apply.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import pytest
import pytest_asyncio
from inspect_ai.util._sandbox.self_check import *  # noqa: F403

from tests.contract.docker_launcher import ContractSandbox
from tests.e2e.kind_cluster import ALPINE, DEBIAN, KindSandbox, open_sandbox
from trialpool.kube import KubeAccess

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass
class Config:
    id: str
    image: str
    default_user: str | None
    workdir: str
    xfails: dict[str, str] = field(default_factory=dict)
    skips: dict[str, str] = field(default_factory=dict)


CONFIGS = [
    Config(
        id="debian-root",
        image=DEBIAN,
        default_user=None,
        workdir="/",
        xfails={
            "test_write_text_file_without_permissions": "root can overwrite a read-only file",
            "test_write_binary_file_without_permissions": "root can overwrite a read-only file",
        },
        skips={"test_read_file_not_allowed": "root can read files without read bits"},
    ),
    Config(
        id="debian-nonroot-default", image=DEBIAN, default_user="nonroot", workdir="/home/nonroot"
    ),
    Config(
        id="alpine-nonroot-default", image=ALPINE, default_user="nonroot", workdir="/home/nonroot"
    ),
]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=CONFIGS, ids=lambda c: c.id)
async def _config_and_env(
    request: pytest.FixtureRequest, kube: KubeAccess
) -> AsyncIterator[tuple[Config, ContractSandbox]]:
    cfg: Config = request.param
    box = KindSandbox.create(cfg.image)
    try:
        env = await open_sandbox(box, kube, default_user=cfg.default_user, workdir=cfg.workdir)
        yield cfg, env
        assert env.core.fenced is None, env.core.fenced
    finally:
        box.delete()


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
