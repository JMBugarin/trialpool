"""Inspect's conformance suite through the provider on real warm-pool claims (DESIGN.md, 17).

Each configuration gets a ``SandboxTemplate`` with the launcher wiring and a
warm pool of one. ``task_init`` and ``sample_init`` claim the member through
the agent-sandbox controller, bind and verify it and return the environment
the unchanged suite runs against over pod-exec. ``sample_cleanup`` and
``task_cleanup`` must then leave no claim or holder Lease behind.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import pytest
import pytest_asyncio
from inspect_ai.util._sandbox.self_check import *  # noqa: F403

from tests.e2e.kind_cluster import (
    ALPINE,
    CONTAINER,
    DEBIAN,
    NAMESPACE,
    KindPool,
    managed,
)
from trialpool.config import EnvironmentSpec, TrialpoolConfig
from trialpool.provider import TrialpoolSandboxEnvironment

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass
class Config:
    id: str
    image: str
    default_user: str | None
    #: Pinned on the template's container, or set in the configuration.
    template_workdir: str
    working_dir: str | None = None
    xfails: dict[str, str] = field(default_factory=dict)
    skips: dict[str, str] = field(default_factory=dict)


CONFIGS = [
    Config(
        id="debian-root",
        image=DEBIAN,
        default_user=None,
        template_workdir="/",
        xfails={
            "test_write_text_file_without_permissions": "root can overwrite a read-only file",
            "test_write_binary_file_without_permissions": "root can overwrite a read-only file",
        },
        skips={"test_read_file_not_allowed": "root can read files without read bits"},
    ),
    Config(
        id="debian-nonroot-default",
        image=DEBIAN,
        default_user="nonroot",
        template_workdir="/home/nonroot",
    ),
    Config(
        id="alpine-nonroot-default",
        image=ALPINE,
        default_user="nonroot",
        template_workdir="/",
        working_dir="/home/nonroot",
    ),
]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=CONFIGS, ids=lambda c: c.id)
async def _config_and_env(
    request: pytest.FixtureRequest, kubeconfig_env: None
) -> AsyncIterator[tuple[Config, TrialpoolSandboxEnvironment]]:
    cfg: Config = request.param
    pool = KindPool.create(cfg.image, working_dir=cfg.template_workdir)
    config = TrialpoolConfig(
        namespace=NAMESPACE,
        environments={
            "default": EnvironmentSpec(
                warm_pool=pool.name,
                container=CONTAINER,
                default_user=cfg.default_user,
                working_dir=cfg.working_dir,
            )
        },
    )
    try:
        await TrialpoolSandboxEnvironment.task_init("startup", config)
        environments = await TrialpoolSandboxEnvironment.sample_init("task", config, {})
        env = environments["default"]
        assert isinstance(env, TrialpoolSandboxEnvironment)
        run_id = env.allocation.identity.run_id
        evidence = env.allocation.evidence
        assert evidence is not None
        assert evidence.warm_hit, evidence
        try:
            yield cfg, env
            assert env.core.fenced is None, env.core.fenced
        finally:
            await TrialpoolSandboxEnvironment.sample_cleanup(
                "task", config, environments, interrupted=False
            )
            await TrialpoolSandboxEnvironment.task_cleanup("shutdown", config, cleanup=True)
        assert managed("sandboxclaims", run_id) == []
        assert managed("leases", run_id) == []
    finally:
        pool.delete()


@pytest.fixture
def sandbox_env(
    request: pytest.FixtureRequest, _config_and_env: tuple[Config, TrialpoolSandboxEnvironment]
) -> TrialpoolSandboxEnvironment:
    cfg, env = _config_and_env
    name = request.node.originalname
    if name in cfg.skips:
        pytest.skip(cfg.skips[name])
    if name in cfg.xfails:
        request.node.add_marker(pytest.mark.xfail(reason=cfg.xfails[name], strict=True))
    return env
