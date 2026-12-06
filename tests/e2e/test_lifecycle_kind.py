"""The lifecycle against the real agent-sandbox controller (DESIGN.md, 11 and 12).

Pool misses in both ``pool_miss`` modes, holder loss on the real API, and
the two cleanup commands as an operator runs them: ``trialpool gc`` for an
abandoned allocation and ``inspect sandbox cleanup trialpool ID`` for a
sample retained by ``--no-sandbox-cleanup``.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import anyio
import pytest

from tests.e2e.kind_cluster import (
    CONTAINER,
    DEBIAN,
    NAMESPACE,
    KindPool,
    kubeconfig,
    kubectl,
    managed,
)
from trialpool.config import EnvironmentSpec, TrialpoolConfig
from trialpool.errors import PoolMissError, TransportError
from trialpool.identity import Identity, process_run_id
from trialpool.kube import KubeAccess
from trialpool.kubeapi import KubeApi
from trialpool.lifecycle import Lifecycle
from trialpool.provider import TrialpoolSandboxEnvironment

pytestmark = pytest.mark.asyncio(loop_scope="module")


def config(pool: KindPool, **settings: Any) -> TrialpoolConfig:
    spec = EnvironmentSpec(warm_pool=pool.name, container=CONTAINER)
    return TrialpoolConfig(namespace=NAMESPACE, environments={"default": spec}, **settings)


def names(items: list[dict[str, Any]]) -> set[str]:
    return {item["metadata"]["name"] for item in items}


def command(program: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run one of this environment's console scripts against the kind cluster."""
    return subprocess.run(  # noqa: S603 - fixed programs, test-controlled arguments
        [str(Path(sys.executable).parent / program), *args],
        env={**os.environ, "KUBECONFIG": kubeconfig()},
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )


def wait_gone(kind: str, name: str, timeout: float = 120) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not kubectl("get", kind, name, "--ignore-not-found", "-o", "name").strip():
            return
        time.sleep(0.5)
    raise TimeoutError(f"{kind}/{name} still exists after {timeout} s")


@pytest.fixture(scope="module")
def warm() -> Iterator[KindPool]:
    pool = KindPool.create(DEBIAN, working_dir="/", replicas=2)
    yield pool
    pool.delete()


@pytest.fixture(scope="module")
def empty() -> Iterator[KindPool]:
    pool = KindPool.create(DEBIAN, working_dir="/", replicas=0)
    yield pool
    pool.delete()


async def test_a_pool_miss_fails_the_sample_and_leaves_nothing(
    empty: KindPool, kubeconfig_env: None
) -> None:
    leases = names(managed("leases", process_run_id()))
    with pytest.raises(PoolMissError) as exc:
        await TrialpoolSandboxEnvironment.sample_init("task", config(empty), {})
    assert exc.value.reason == "cold_created"
    claims = [c for c in managed("sandboxclaims") if c["spec"]["warmPoolRef"]["name"] == empty.name]
    assert claims == []
    assert names(managed("leases", process_run_id())) == leases


async def test_record_mode_keeps_a_cold_sandbox(empty: KindPool, kubeconfig_env: None) -> None:
    cfg = config(empty, pool_miss="record")
    environments = await TrialpoolSandboxEnvironment.sample_init("task", cfg, {})
    env = environments["default"]
    assert isinstance(env, TrialpoolSandboxEnvironment)
    claim = env.allocation.claim_name or ""
    try:
        evidence = env.allocation.evidence
        assert evidence is not None
        assert (evidence.provenance, evidence.warm_hit, evidence.reason) == (
            "cold",
            False,
            "cold_created",
        )
        result = await env.exec(["echo", "cold"])
        assert (result.returncode, result.stdout) == (0, "cold\n")
    finally:
        await TrialpoolSandboxEnvironment.sample_cleanup("task", cfg, environments, False)
    assert claim not in names(managed("sandboxclaims"))


async def test_losing_the_holder_fences_and_retires(warm: KindPool, kubeconfig_env: None) -> None:
    cfg = config(warm)
    environments = await TrialpoolSandboxEnvironment.sample_init("task", cfg, {})
    env = environments["default"]
    assert isinstance(env, TrialpoolSandboxEnvironment)
    binding = env.allocation.binding
    assert binding is not None
    try:
        kubectl("delete", "lease", env.allocation.holder.name)
        # The next renewal, at most 10 s away, finds the Lease gone (12.5).
        with anyio.fail_after(40):
            while env.allocation.finished is None:  # noqa: ASYNC110 - polls another task's state
                await anyio.sleep(0.2)
        assert env.core.fenced is not None
        with pytest.raises(TransportError):
            await env.exec(["true"])
    finally:
        await TrialpoolSandboxEnvironment.sample_cleanup("task", cfg, environments, False)
    assert binding.claim_name not in names(managed("sandboxclaims"))
    wait_gone("pod", binding.pod_name)


async def test_trialpool_gc_fences_and_sweeps_an_abandoned_allocation(
    warm: KindPool, kube: KubeAccess
) -> None:
    run = f"e2e-gc-{uuid.uuid4().hex[:12]}"
    lifecycle = Lifecycle(KubeApi(kube), config(warm), task="task")
    allocation = await lifecycle.allocate("default", Identity(run, "eval-1", 1, 1, "default"))
    binding = allocation.binding
    assert binding is not None
    await allocation.holder.stop()  # the driver is gone
    gc = ("gc", "--run-id", run, "--namespace", NAMESPACE)

    live = command("trialpool", *gc)
    assert live.returncode == 2, live
    assert f"lease {allocation.holder.name}: skipped (live, renewed" in live.stdout
    assert allocation.claim_name in names(managed("sandboxclaims", run))

    forced = command("trialpool", *gc, "--force")
    assert forced.returncode == 0, forced
    assert forced.stdout.splitlines()[2:] == [
        f"lease {allocation.holder.name}: fenced (live)",
        f"claim {allocation.claim_name}: deleted",
        f"lease {allocation.holder.name}: deleted",
    ]
    assert managed("sandboxclaims", run) == []
    assert managed("leases", run) == []
    # Kubernetes collects the bound Sandbox and its pod with the claim.
    wait_gone("pod", binding.pod_name)
    assert command("trialpool", *gc).stdout.endswith("no Trialpool objects selected\n")


async def test_inspect_cleanup_removes_a_retained_sample(
    warm: KindPool, kubeconfig_env: None
) -> None:
    cfg = config(warm)
    await TrialpoolSandboxEnvironment.task_init("startup", cfg)
    environments = await TrialpoolSandboxEnvironment.sample_init("task", cfg, {})
    env = environments["default"]
    assert isinstance(env, TrialpoolSandboxEnvironment)
    claim = env.allocation.claim_name or ""
    # inspect eval --no-sandbox-cleanup: no sample_cleanup, task_cleanup without cleanup.
    await TrialpoolSandboxEnvironment.task_cleanup("shutdown", cfg, cleanup=False)
    assert env.allocation.finished == "retained"
    assert claim in names(managed("sandboxclaims"))

    done = command("inspect", "sandbox", "cleanup", "trialpool", claim)
    assert done.returncode == 0, done
    assert f"claim {claim}: deleted" in done.stdout
    assert claim not in names(managed("sandboxclaims"))
    assert env.allocation.holder.name not in names(managed("leases"))
    unknown = command("inspect", "sandbox", "cleanup", "trialpool", claim)
    assert unknown.returncode == 2, unknown
