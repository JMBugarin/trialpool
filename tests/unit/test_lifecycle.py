"""Claims, holder Leases, binding, rollback and retirement (DESIGN.md, 11 and 12).

The lifecycle runs against :mod:`tests.unit.kube_fake`, an in-memory API
server with agent-sandbox's claim binding.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from tests.unit.kube_fake import POOL_LABEL, Controller, FakeApi, write_kubeconfig
from trialpool import holder as holder_mod
from trialpool import lifecycle as lc
from trialpool.config import EnvironmentSpec, TrialpoolConfig
from trialpool.errors import ConfigurationError, InfraError, PoolMissError
from trialpool.holder import FENCED, LIVE, RETAINED, state_of
from trialpool.identity import ANN_ATTEMPT, ANN_IDENTITY, ANN_INTENDED, ANN_SCOPE, Identity
from trialpool.kube import KubeAccess
from trialpool.kubeapi import (
    CLAIMS,
    LEASES,
    PODS,
    SANDBOXES,
    WARM_POOLS,
    ApiUnavailable,
    KubeApi,
    path,
)
from trialpool.transport import BindingError

NS = "ns"
CLAIMS_PATH = path(CLAIMS, NS)
LEASES_PATH = path(LEASES, NS)
PODS_PATH = path(PODS, NS)
SANDBOXES_PATH = path(SANDBOXES, NS)

pytestmark = pytest.mark.asyncio


@dataclass
class Cluster:
    api: FakeApi
    controller: Controller
    kube: KubeApi
    tmp_path: Path

    def lifecycle(self, **settings: Any) -> lc.Lifecycle:
        values: dict[str, Any] = {
            "namespace": NS,
            "environments": {"default": EnvironmentSpec(warm_pool="pool", container="task")},
            "ready_timeout_s": 2.0,
        }
        values.update(settings)
        return lc.Lifecycle(self.kube, TrialpoolConfig(**values), task="task-a", revision="r1")

    def claims(self) -> list[dict[str, Any]]:
        return self.api.items(CLAIMS_PATH)

    def leases(self) -> list[dict[str, Any]]:
        return self.api.items(LEASES_PATH)


@pytest.fixture(autouse=True)
def _fast_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lc, "POST_BACKOFF_S", (0.0, 0.0, 0.0, 0.0))
    monkeypatch.setattr(lc, "POLL_S", 0.02)


@pytest_asyncio.fixture
async def cluster(tmp_path: Path) -> AsyncIterator[Cluster]:
    api = FakeApi()
    server = await api.start()
    access = await KubeAccess.load(config_file=write_kubeconfig(tmp_path, server))
    controller = Controller(api, NS)
    try:
        yield Cluster(api, controller, KubeApi(access, timeout_s=2.0), tmp_path)
    finally:
        await access.aclose()
        await api.close()


def identity(sample: int | str = 1, environment: str = "default") -> Identity:
    return Identity("run-1", "eval-1", sample, 1, environment)


async def test_warm_allocation_binds_an_observed_member(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 2)
    life = cluster.lifecycle()
    who = identity()
    allocation = await life.allocate("default", who)
    try:
        evidence = allocation.evidence
        assert evidence is not None
        assert (evidence.provenance, evidence.ready_before_claim) == ("warm", True)
        assert evidence.warm_hit
        assert evidence.reason is None

        (claim,) = cluster.claims()
        assert claim["metadata"]["name"] == who.claim_name(0)
        annotations = claim["metadata"]["annotations"]
        assert annotations[ANN_IDENTITY] == who.canonical().decode()
        assert annotations[ANN_ATTEMPT] == allocation.token
        assert annotations[ANN_SCOPE] == life.scope
        (lease,) = cluster.leases()
        assert claim["metadata"]["ownerReferences"] == [
            {
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "name": lease["metadata"]["name"],
                "uid": lease["metadata"]["uid"],
                "controller": False,
                "blockOwnerDeletion": False,
            }
        ]
        spec = claim["spec"]
        assert spec["warmPoolRef"] == {"name": "pool"}
        assert spec["lifecycle"]["shutdownPolicy"] == "Delete"
        assert spec["lifecycle"]["shutdownTime"] == allocation.shutdown_time
        # Either would force a cold start (2.4).
        assert "env" not in spec
        assert "volumeClaimTemplates" not in spec
        assert spec["additionalPodMetadata"]["labels"] == who.labels()

        assert state_of(lease) == LIVE
        assert lease["metadata"]["annotations"][ANN_INTENDED] == who.claim_name(0)

        binding = allocation.binding
        assert binding is not None
        (adopted,) = cluster.controller.adopted
        sandbox = cluster.api.get(SANDBOXES_PATH, adopted)
        pod = cluster.api.get(PODS_PATH, adopted)
        assert sandbox is not None
        assert pod is not None
        assert (binding.claim_name, binding.claim_uid) == (
            claim["metadata"]["name"],
            claim["metadata"]["uid"],
        )
        assert (binding.sandbox_name, binding.sandbox_uid) == (adopted, sandbox["metadata"]["uid"])
        assert (binding.pod_name, binding.pod_uid) == (adopted, pod["metadata"]["uid"])
        assert binding.container == "task"
        assert binding.container_id == pod["status"]["containerStatuses"][0]["containerID"]
        assert (binding.lease_name, binding.lease_uid) == (
            lease["metadata"]["name"],
            lease["metadata"]["uid"],
        )
        await life.verify(allocation)
    finally:
        await life.retire(allocation)
    assert cluster.claims() == []
    assert cluster.leases() == []
    # The claim's Sandbox and Pod went with it.
    assert cluster.api.get(SANDBOXES_PATH, adopted) is None


async def test_a_cold_claim_is_a_pool_miss_and_is_rolled_back(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 0)
    life = cluster.lifecycle()
    with pytest.raises(PoolMissError) as info:
        await life.allocate("default", identity())
    assert info.value.reason == "cold_created"
    assert cluster.claims() == []
    assert cluster.leases() == []
    assert cluster.api.items(SANDBOXES_PATH) == []


async def test_record_mode_keeps_a_cold_claim(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 0)
    life = cluster.lifecycle(pool_miss="record")
    allocation = await life.allocate("default", identity())
    evidence = allocation.evidence
    assert evidence is not None
    assert (evidence.provenance, evidence.warm_hit, evidence.reason) == (
        "cold",
        False,
        "cold_created",
    )
    await life.retire(allocation)
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_a_failed_observation_leaves_readiness_unproven(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.fail("GET", rf"^{SANDBOXES_PATH}$", 503)
    life = cluster.lifecycle(pool_miss="record")
    allocation = await life.allocate("default", identity())
    evidence = allocation.evidence
    assert evidence is not None
    assert not evidence.observation.complete
    assert (evidence.provenance, evidence.ready_before_claim, evidence.reason) == (
        "warm",
        None,
        "readiness_evidence_missing",
    )
    await life.retire(allocation)


async def test_a_member_adopted_before_it_was_ready_is_not_a_warm_hit(cluster: Cluster) -> None:
    pool = cluster.controller.add_pool("pool", 0)
    cluster.controller.add_member(pool, "pool-late", ready=False)
    cluster.controller.auto_bind = False
    life = cluster.lifecycle(pool_miss="record")
    posted = asyncio.Event()
    cluster.api.on_create.append(
        lambda collection, obj: posted.set() if collection == CLAIMS_PATH else None
    )
    task = asyncio.create_task(life.allocate("default", identity()))
    await asyncio.wait_for(posted.wait(), 5)
    # The controller's fallback adopts an unready member, which then starts.
    late = cluster.controller.add_pod
    cluster.api.remove(PODS_PATH, "pool-late")
    sandbox = cluster.api.get(SANDBOXES_PATH, "pool-late")
    assert sandbox is not None
    late(sandbox, labels={POOL_LABEL: "pool"})
    cluster.controller.bind(cluster.claims()[0]["metadata"]["name"])
    allocation = await task
    evidence = allocation.evidence
    assert evidence is not None
    assert (evidence.provenance, evidence.ready_before_claim, evidence.reason) == (
        "warm",
        False,
        "not_observed_ready_before_submit",
    )
    await life.retire(allocation)


async def test_a_name_owned_by_another_attempt_moves_to_the_next_slot(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 2)
    who = identity()
    foreign = cluster.api.add(
        CLAIMS_PATH,
        {
            "metadata": {
                "name": who.claim_name(0),
                "annotations": {ANN_ATTEMPT: "another", ANN_IDENTITY: who.canonical().decode()},
            },
            "spec": {"warmPoolRef": {"name": "pool"}},
        },
    )
    life = cluster.lifecycle()
    allocation = await life.allocate("default", who)
    assert allocation.claim_name == who.claim_name(1)
    assert allocation.intended == [who.claim_name(0), who.claim_name(1)]
    await life.retire(allocation)
    # Rollback and retirement leave the other attempt's claim alone.
    assert [c["metadata"]["uid"] for c in cluster.claims()] == [foreign["metadata"]["uid"]]


async def test_an_answer_lost_after_the_claim_was_stored_is_reconciled(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.fail("POST", rf"^{CLAIMS_PATH}$", 503, apply=True)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    assert len(cluster.claims()) == 1
    assert allocation.claim_uid == cluster.claims()[0]["metadata"]["uid"]
    assert allocation.unresolved == set()
    await life.retire(allocation)


async def test_a_dropped_create_is_repeated_with_the_same_name(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.fail("POST", rf"^{CLAIMS_PATH}$", 0)
    who = identity()
    life = cluster.lifecycle()
    allocation = await life.allocate("default", who)
    assert allocation.claim_name == who.claim_name(0)
    assert cluster.api.count("POST", rf"^{CLAIMS_PATH}$") == 2
    await life.retire(allocation)


async def test_an_unresolved_create_fences_the_holder_on_rollback(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.fail("POST", rf"^{CLAIMS_PATH}$", 0, times=lc.POST_ATTEMPTS)
    life = cluster.lifecycle()
    with pytest.raises(InfraError) as info:
        await life.allocate("default", identity())
    assert info.value.kind == "api_unavailable"
    assert cluster.claims() == []
    assert cluster.leases() == []
    # A POST that lands late finds its owner gone: the Lease was fenced, then deleted.
    lease_writes = [p for m, p in cluster.api.requests if m == "PUT" and p.startswith(LEASES_PATH)]
    assert lease_writes, "the Lease was never marked fenced"


@pytest.mark.parametrize(
    ("method", "target"),
    [("POST", LEASES_PATH), ("GET", path(WARM_POOLS, NS, "pool")), ("POST", CLAIMS_PATH)],
    ids=["holder-lease", "warm-pool", "claim"],
)
async def test_a_permanent_api_failure_is_a_configuration_error(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, method: str, target: str
) -> None:
    cluster.controller.add_pool("pool", 1)
    real = cluster.kube.request
    calls: list[str] = []

    async def request(verb: str, url_path: str, **kwargs: Any) -> dict[str, Any]:
        if (verb, url_path) == (method, target):
            calls.append(url_path)
            raise ApiUnavailable(
                f"{verb} {url_path}: the API server's certificate is not trusted",
                sent=False,
                permanent=True,
            )
        return await real(verb, url_path, **kwargs)

    monkeypatch.setattr(cluster.kube, "request", request)
    with pytest.raises(ConfigurationError, match="not trusted"):
        await cluster.lifecycle().allocate("default", identity())
    assert calls == [target]  # no repeat
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_a_sandbox_bound_to_another_claim_is_rolled_back(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)

    def relabel(collection: str, obj: dict[str, Any]) -> None:
        if collection == CLAIMS_PATH:
            name = cluster.controller.adopted[-1]
            cluster.api.update(
                SANDBOXES_PATH,
                name,
                lambda s: s["metadata"]["labels"].update({"agents.x-k8s.io/claim-uid": "other"}),
            )

    cluster.api.on_create.append(relabel)
    life = cluster.lifecycle()
    with pytest.raises(InfraError) as info:
        await life.allocate("default", identity())
    assert info.value.kind == "owner_mismatch"
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_invalid_pod_metadata_is_a_configuration_error(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.controller.auto_bind = False

    def reject(collection: str, obj: dict[str, Any]) -> None:
        if collection == CLAIMS_PATH:
            cluster.api.update(
                CLAIMS_PATH,
                obj["metadata"]["name"],
                lambda c: c.update(
                    status={
                        "conditions": [
                            {
                                "type": "Ready",
                                "status": "False",
                                "reason": "InvalidMetadata",
                                "message": "label domain not allowed",
                            }
                        ]
                    }
                ),
            )

    cluster.api.on_create.append(reject)
    life = cluster.lifecycle()
    with pytest.raises(ConfigurationError, match="allowed-label-domains"):
        await life.allocate("default", identity())
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_an_unbound_claim_times_out(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.controller.auto_bind = False
    life = cluster.lifecycle(ready_timeout_s=0.3)
    with pytest.raises(InfraError) as info:
        await life.allocate("default", identity())
    assert (info.value.phase, info.value.kind) == ("bind", "bind_timeout")
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_a_restarted_container_is_refused(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.update(
        PODS_PATH,
        "pool-0",
        lambda p: p["status"]["containerStatuses"][0].update(restartCount=1),
    )
    life = cluster.lifecycle()
    with pytest.raises(InfraError) as info:
        await life.allocate("default", identity())
    assert info.value.kind == "container_restarted"


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (lambda c: c.api.remove(PODS_PATH, "pool-0"), "a bound object is gone"),
        (
            lambda c: c.api.update(
                PODS_PATH,
                "pool-0",
                lambda p: p["status"]["containerStatuses"][0].update(restartCount=1),
            ),
            "restarted",
        ),
        (
            lambda c: c.api.update(
                PODS_PATH,
                "pool-0",
                lambda p: p["status"]["containerStatuses"][0].update(containerID="containerd://x"),
            ),
            "was replaced",
        ),
        (
            lambda c: c.api.update(
                CLAIMS_PATH,
                c.claims()[0]["metadata"]["name"],
                lambda o: o["metadata"]["annotations"].update({ANN_ATTEMPT: "other"}),
            ),
            "attempt token changed",
        ),
        (
            lambda c: c.api.update(
                LEASES_PATH,
                c.leases()[0]["metadata"]["name"],
                lambda o: o["spec"].update(holderIdentity="someone-else"),
            ),
            "no longer held",
        ),
    ],
    ids=["pod-gone", "restarted", "container-replaced", "claim-token", "lease-holder"],
)
async def test_verify_fences_on_a_changed_binding(
    cluster: Cluster, change: Any, problem: str
) -> None:
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    change(cluster)
    with pytest.raises(BindingError, match=problem) as info:
        await life.verify(allocation)
    assert info.value.fence
    await life.retire(allocation)


async def test_verify_without_an_answer_is_retryable(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    cluster.api.fail("GET", rf"^{PODS_PATH}/", 503)
    with pytest.raises(BindingError) as info:
        await life.verify(allocation)
    assert (info.value.fence, info.value.retryable, info.value.kind) == (False, True, "connect")
    await life.verify(allocation)
    await life.retire(allocation)


async def test_retiring_without_cleanup_retains_the_claim(cluster: Cluster) -> None:
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    await life.retire(allocation, cleanup=False)
    (lease,) = cluster.leases()
    assert state_of(lease) == RETAINED
    assert len(cluster.claims()) == 1
    with pytest.raises(BindingError):
        await life.verify(allocation)


# --- holder authority around verification and retirement (12.5, 12.6) ----------------------


class Clock:
    """``time.monotonic`` for the holder, moved forward by the test."""

    def __init__(self) -> None:
        self.offset = 0.0

    def monotonic(self) -> float:
        return time.monotonic() + self.offset


def _take_over(lease: dict[str, Any]) -> None:
    lease["spec"]["holderIdentity"] = "trialpool/another-worker"


async def test_verify_checks_the_deadline_again_after_its_reads(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    monkeypatch.setattr(holder_mod, "time", clock)
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    lease_get = cluster.api.hold("GET", rf"^{LEASES_PATH}/")
    check = asyncio.create_task(life.verify(allocation))
    await asyncio.wait_for(lease_get.arrived.wait(), 5)
    # The deadline passes while the binding is being read.
    clock.offset += holder_mod.DISPATCH_WINDOW_S + 1
    lease_get.release.set()
    with pytest.raises(BindingError, match="no renewal was acknowledged") as info:
        await check
    assert info.value.fence
    await life.retire(allocation)
    # The claim goes by its exact UID; the Lease is left to GC.
    assert cluster.claims() == []
    assert [state_of(lease) for lease in cluster.leases()] == [LIVE]


async def test_a_lease_taken_by_another_holder_ends_authority_and_stays(
    cluster: Cluster,
) -> None:
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    cluster.api.update(LEASES_PATH, allocation.holder.name, _take_over)
    with pytest.raises(BindingError, match="no longer held"):
        await life.verify(allocation)
    assert allocation.holder.lost is not None
    assert "another holder took it" in allocation.holder.lost
    await life.retire(allocation)
    assert cluster.claims() == []
    (lease,) = cluster.leases()
    assert lease["spec"]["holderIdentity"] == "trialpool/another-worker"
    assert state_of(lease) == LIVE


@pytest.mark.parametrize("moment", ["before the fence", "after the fence"])
async def test_retirement_leaves_a_lease_taken_over_meanwhile(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, moment: str
) -> None:
    cluster.controller.add_pool("pool", 1)
    life = cluster.lifecycle()
    allocation = await life.allocate("default", identity())
    name = allocation.holder.name
    replace, delete = cluster.kube.replace, cluster.kube.delete

    async def replace_after_takeover(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        if url_path.endswith(f"/{name}") and moment == "before the fence":
            cluster.api.update(LEASES_PATH, name, _take_over)
        return await replace(url_path, body)

    async def delete_after_takeover(url_path: str, **options: Any) -> dict[str, Any]:
        if url_path.endswith(f"/{name}") and moment == "after the fence":
            cluster.api.update(LEASES_PATH, name, _take_over)
        return await delete(url_path, **options)

    monkeypatch.setattr(cluster.kube, "replace", replace_after_takeover)
    monkeypatch.setattr(cluster.kube, "delete", delete_after_takeover)
    await life.retire(allocation)
    assert cluster.claims() == []
    (lease,) = cluster.leases()
    assert lease["spec"]["holderIdentity"] == "trialpool/another-worker"
    expected = LIVE if moment == "before the fence" else FENCED
    assert state_of(lease) == expected


async def test_an_unresolved_create_without_authority_leaves_the_lease(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    cluster.controller.add_pool("pool", 1)
    cluster.api.fail("POST", rf"^{CLAIMS_PATH}$", 0, times=lc.POST_ATTEMPTS)
    create = cluster.kube.create

    async def taken_over(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        if url_path == CLAIMS_PATH:
            (lease,) = cluster.leases()
            cluster.api.update(LEASES_PATH, lease["metadata"]["name"], _take_over)
        return await create(url_path, body)

    monkeypatch.setattr(cluster.kube, "create", taken_over)
    life = cluster.lifecycle()
    with pytest.raises(InfraError):
        await life.allocate("default", identity())
    # The rollback's fence conflicts with the new holder, so nothing is deleted.
    (lease,) = cluster.leases()
    assert lease["spec"]["holderIdentity"] == "trialpool/another-worker"
    assert state_of(lease) == LIVE
