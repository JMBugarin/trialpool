"""Cleanup of claims and holder Leases left behind (DESIGN.md, 12.7).

Leftovers are made by the real lifecycle against :mod:`tests.unit.kube_fake`,
then abandoned: the holder stops renewing and its renewTime is moved back.
"""

from __future__ import annotations

import copy
import datetime
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from tests.unit.kube_fake import Controller, FakeApi, write_kubeconfig
from trialpool import gc
from trialpool import lifecycle as lc
from trialpool.cli import _parser, main, run_gc
from trialpool.config import EnvironmentSpec, TrialpoolConfig
from trialpool.gc import Collector
from trialpool.holder import FENCED, RELEASED, RETAINED, micro_time, state_of
from trialpool.identity import (
    ANN_ATTEMPT,
    ANN_IDENTITY,
    ANN_RUN,
    ANN_SCOPE,
    ANN_STATE,
    LABEL_RUN,
    LABEL_SAMPLE,
    Identity,
)
from trialpool.kube import KubeAccess
from trialpool.kubeapi import CLAIMS, LEASES, KubeApi, path
from trialpool.lifecycle import Allocation
from trialpool.provider import TrialpoolSandboxEnvironment

NS = "ns"
RUN = "run-1"
CLAIMS_PATH = path(CLAIMS, NS)
LEASES_PATH = path(LEASES, NS)


@dataclass
class Cluster:
    api: FakeApi
    kube: KubeApi
    kubeconfig: str

    def claims(self) -> list[str]:
        return sorted(c["metadata"]["name"] for c in self.api.items(CLAIMS_PATH))

    def leases(self) -> list[str]:
        return sorted(item["metadata"]["name"] for item in self.api.items(LEASES_PATH))

    def writes(self) -> list[tuple[str, str]]:
        return [(m, p) for m, p in self.api.requests if m not in ("GET",)]


@pytest.fixture(autouse=True)
def _fast_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lc, "POST_BACKOFF_S", (0.0, 0.0, 0.0, 0.0))
    monkeypatch.setattr(lc, "POLL_S", 0.02)


@pytest_asyncio.fixture
async def cluster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Cluster]:
    api = FakeApi()
    server = await api.start()
    kubeconfig = write_kubeconfig(tmp_path, server, namespace=NS)
    monkeypatch.setenv("KUBECONFIG", kubeconfig)
    access = await KubeAccess.load(config_file=kubeconfig)
    controller = Controller(api, NS)
    controller.add_pool("pool", 4)
    try:
        yield Cluster(api, KubeApi(access, timeout_s=2.0), kubeconfig)
    finally:
        await access.aclose()
        await api.close()


def lifecycle(cluster: Cluster) -> lc.Lifecycle:
    config = TrialpoolConfig(
        namespace=NS,
        environments={"default": EnvironmentSpec(warm_pool="pool", container="task")},
        ready_timeout_s=2.0,
    )
    return lc.Lifecycle(cluster.kube, config, task="task-a")


async def leftover(
    cluster: Cluster,
    sample: int = 1,
    *,
    run: str = RUN,
    state: str | None = None,
    age: float = 60.0,
) -> Allocation:
    """An allocation whose driver went away ``age`` seconds after its last renewal."""
    allocation = await lifecycle(cluster).allocate(
        "default", Identity(run, "eval-1", sample, 1, "default")
    )
    await allocation.holder.stop()
    renewed = datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=age)

    def abandon(lease: dict[str, Any]) -> None:
        lease["spec"]["renewTime"] = micro_time(renewed)
        if state is not None:
            lease["metadata"]["annotations"][ANN_STATE] = state

    cluster.api.update(LEASES_PATH, allocation.holder.name, abandon)
    cluster.api.requests.clear()
    return allocation


# --- selection and liveness ----------------------------------------------------------------


async def test_an_abandoned_holder_is_fenced_then_swept(cluster: Cluster) -> None:
    allocation = await leftover(cluster)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert cluster.claims() == []
    assert cluster.leases() == []
    assert report.exit_code == 0
    claim, lease = allocation.claim_name, allocation.holder.name
    assert [str(line) for line in report.lines] == [
        f"lease {lease}: fenced (live)",
        f"claim {claim}: deleted",
        f"lease {lease}: deleted",
    ]
    # Claims are listed before Leases; a Lease always exists before its claims.
    lists = [p for m, p in cluster.api.requests if p in (CLAIMS_PATH, LEASES_PATH)]
    assert lists == [CLAIMS_PATH, LEASES_PATH]
    # Fenced first, the claim swept next, the Lease last (12.7).
    assert [m for m, _ in cluster.writes()] == ["PUT", "DELETE", "DELETE"]
    assert cluster.writes()[1][1].endswith(f"/sandboxclaims/{claim}")


async def test_a_live_holder_is_skipped_unless_forced(cluster: Cluster) -> None:
    allocation = await leftover(cluster, age=5)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert cluster.writes() == []
    assert str(report.lines[0]).startswith(
        f"lease {allocation.holder.name}: skipped (live, renewed"
    )
    assert "--force" in str(report.lines[0])
    assert str(report.lines[1]) == f"claim {allocation.claim_name}: skipped (its holder is live)"
    forced = await Collector(cluster.kube, NS, force=True).run(run_id=RUN)
    assert forced.exit_code == 0
    assert cluster.claims() == []
    assert cluster.leases() == []


@pytest.mark.parametrize("state", [RETAINED, RELEASED, FENCED])
async def test_a_finished_holder_is_selected_at_once(cluster: Cluster, state: str) -> None:
    await leftover(cluster, state=state, age=0)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 0
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_a_dry_run_writes_nothing(cluster: Cluster) -> None:
    allocation = await leftover(cluster)
    report = await Collector(cluster.kube, NS, dry_run=True).run(run_id=RUN)
    assert cluster.writes() == []
    assert [line.action for line in report.lines] == ["would fence", "would delete", "would delete"]
    assert cluster.claims() == [allocation.claim_name]
    assert state_of(cluster.api.items(LEASES_PATH)[0]) != FENCED


async def test_another_run_is_left_alone(cluster: Cluster) -> None:
    mine = await leftover(cluster, 1)
    other = await leftover(cluster, 2, run="run-2")
    await Collector(cluster.kube, NS).run(run_id=RUN)
    assert cluster.claims() == [other.claim_name]
    assert cluster.leases() == [other.holder.name]
    assert mine.claim_name not in cluster.claims()


async def test_a_claim_whose_lease_is_gone_is_deleted(cluster: Cluster) -> None:
    allocation = await leftover(cluster)
    # The Lease disappears without Kubernetes collecting its dependents yet.
    del cluster.api.objects[LEASES_PATH][allocation.holder.name]
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert cluster.claims() == []
    assert [str(line) for line in report.lines] == [f"claim {allocation.claim_name}: deleted"]


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (
            lambda c: c["annotations"].update({ANN_SCOPE: '{"server":"x","namespace":"ns"}'}),
            "another cluster",
        ),
        (lambda c: c["annotations"].update({ANN_RUN: "run-9"}), "run annotation"),
        (lambda c: c["annotations"].update({ANN_ATTEMPT: "nope"}), "attempt token"),
        (lambda c: c["labels"].update({LABEL_SAMPLE: "0" * 16}), "label"),
        (lambda c: c["ownerReferences"].append(dict(c["ownerReferences"][0], name="x")), "owned"),
        (lambda c: c["annotations"].pop(ANN_IDENTITY), "identity"),
    ],
)
async def test_an_incoherent_claim_is_not_touched(
    cluster: Cluster, change: Any, problem: str
) -> None:
    allocation = await leftover(cluster)
    del cluster.api.objects[LEASES_PATH][allocation.holder.name]
    cluster.api.update(CLAIMS_PATH, allocation.claim_name or "", lambda c: change(c["metadata"]))
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert cluster.claims() == [allocation.claim_name]
    assert cluster.writes() == []
    assert "not verified" in str(report.lines[0])
    assert problem in str(report.lines[0])


async def test_a_renewal_that_wins_the_fence_stops_gc(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    replace = cluster.kube.replace

    async def renewed_first(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        def renew(lease: dict[str, Any]) -> None:
            lease["spec"]["renewTime"] = micro_time()

        cluster.api.update(LEASES_PATH, allocation.holder.name, renew)
        return await replace(url_path, body)

    monkeypatch.setattr(cluster.kube, "replace", renewed_first)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert cluster.claims() == [allocation.claim_name]
    assert state_of(cluster.api.items(LEASES_PATH)[0]) != FENCED
    assert [m for m, _ in cluster.writes()] == ["PUT"]


def _new_uid(claim: dict[str, Any]) -> None:
    claim["metadata"]["uid"] = "replaced"


def _new_owner(claim: dict[str, Any]) -> None:
    claim["metadata"]["ownerReferences"][0]["uid"] = "another-lease"


@pytest.mark.parametrize("change", [_new_uid, _new_owner])
async def test_a_claim_changed_after_selection_is_not_deleted(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, change: Any
) -> None:
    allocation = await leftover(cluster)
    replace = cluster.kube.replace

    async def change_claim(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        cluster.api.update(CLAIMS_PATH, allocation.claim_name or "", change)
        return await replace(url_path, body)

    monkeypatch.setattr(cluster.kube, "replace", change_claim)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert str(report.lines[1]) == (
        f"claim {allocation.claim_name}: skipped (it changed since it was selected)"
    )
    assert cluster.claims() == [allocation.claim_name]
    # The fenced Lease stays for the next pass; Kubernetes must not collect the claim.
    assert str(report.lines[2]) == (
        f"lease {allocation.holder.name}: kept (fenced; a claim of it was skipped)"
    )
    assert cluster.leases() == [allocation.holder.name]
    assert state_of(cluster.api.items(LEASES_PATH)[0]) == FENCED


async def test_a_claim_replaced_before_its_delete_is_skipped(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    delete = cluster.kube.delete

    async def replaced_first(url_path: str, **options: Any) -> None:
        if "sandboxclaims" in url_path:
            cluster.api.update(CLAIMS_PATH, allocation.claim_name or "", _new_uid)
        await delete(url_path, **options)

    monkeypatch.setattr(cluster.kube, "delete", replaced_first)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert str(report.lines[1]) == (
        f"claim {allocation.claim_name}: skipped (replaced before it was deleted)"
    )
    assert cluster.claims() == [allocation.claim_name]
    # The fenced Lease stays for the next pass; Kubernetes must not collect the claim.
    assert str(report.lines[2]) == (
        f"lease {allocation.holder.name}: kept (fenced; a claim of it was skipped)"
    )
    assert cluster.leases() == [allocation.holder.name]
    assert state_of(cluster.api.items(LEASES_PATH)[0]) == FENCED


def _bogus_state(lease: dict[str, Any]) -> None:
    lease["metadata"]["annotations"][ANN_STATE] = "paused"


def _other_scope(lease: dict[str, Any]) -> None:
    lease["metadata"]["annotations"][ANN_SCOPE] = '{"server":"x","namespace":"ns"}'


def _unlisted(lease: dict[str, Any]) -> None:
    # Not selected by the run label, but still the claims' owner by name and UID.
    lease["metadata"]["labels"][LABEL_RUN] = "0" * 16


# --- every dependent of a Lease is accounted for (12.7) ------------------------------------


def _sibling(cluster: Cluster, allocation: Allocation, change: Any = None) -> str:
    """Another claim of the same holder generation, as a late POST of slot 1 leaves it."""
    claim = copy.deepcopy(cluster.api.get(CLAIMS_PATH, allocation.claim_name or "") or {})
    meta = claim["metadata"]
    meta["name"] = allocation.identity.claim_name(1)
    del meta["uid"]
    if change is not None:
        change(meta)
    cluster.api.add(CLAIMS_PATH, claim)
    return str(meta["name"])


def _bad_sample(meta: dict[str, Any]) -> None:
    meta["labels"][LABEL_SAMPLE] = "0" * 16


def _no_run_label(meta: dict[str, Any]) -> None:
    del meta["labels"][LABEL_RUN]


@pytest.mark.parametrize("change", [_bad_sample, _no_run_label], ids=["label", "run-label"])
async def test_a_claim_failing_verification_keeps_its_lease(cluster: Cluster, change: Any) -> None:
    allocation = await leftover(cluster)
    claim, lease = allocation.claim_name or "", allocation.holder.name
    cluster.api.update(CLAIMS_PATH, claim, lambda c: change(c["metadata"]))
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    # Deleting the Lease would let Kubernetes collect the unverified claim.
    assert cluster.claims() == [claim]
    assert cluster.leases() == [lease]
    assert state_of(cluster.api.items(LEASES_PATH)[0]) == FENCED
    lines = [str(line) for line in report.lines]
    assert lines[-1] == f"lease {lease}: kept (fenced; a claim of it was skipped)"
    skipped = [line for line in lines if line.startswith(f"claim {claim}: skipped (not verified")]
    assert len(skipped) == 1
    assert "DELETE" not in [m for m, _ in cluster.writes()]


async def test_a_lease_changed_after_its_fence_is_kept(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    lease = allocation.holder.name
    delete = cluster.kube.delete

    async def changed_first(url_path: str, **options: Any) -> dict[str, Any]:
        if url_path.endswith(f"/leases/{lease}"):
            cluster.api.update(LEASES_PATH, lease, lambda o: o["metadata"]["labels"].update(x="y"))
        return await delete(url_path, **options)

    monkeypatch.setattr(cluster.kube, "delete", changed_first)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert str(report.lines[-1]) == f"lease {lease}: skipped (changed before it was deleted)"
    assert cluster.leases() == [lease]


async def test_inspect_cleanup_covers_the_whole_holder_generation(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    first = await leftover(cluster, 1)
    sibling = _sibling(cluster, first)
    second = await leftover(cluster, 2)
    await TrialpoolSandboxEnvironment.cli_cleanup(first.claim_name)
    assert cluster.claims() == [second.claim_name]
    assert cluster.leases() == [second.holder.name]
    out = capsys.readouterr().out
    assert f"claim {first.claim_name}: deleted" in out
    assert f"claim {sibling}: deleted" in out


async def test_inspect_cleanup_keeps_the_lease_of_an_unverified_sibling(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    first = await leftover(cluster, 1)
    sibling = _sibling(cluster, first, _bad_sample)
    with pytest.raises(SystemExit) as exc:
        await TrialpoolSandboxEnvironment.cli_cleanup(first.claim_name)
    assert exc.value.code == 2
    assert cluster.claims() == [sibling]
    assert cluster.leases() == [first.holder.name]
    out = capsys.readouterr().out
    assert f"claim {first.claim_name}: deleted" in out
    assert f"claim {sibling}: skipped (not verified" in out
    assert f"lease {first.holder.name}: kept" in out


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (_bogus_state, "not a holder state"),
        (_other_scope, "another cluster"),
        (_unlisted, "label"),
    ],
)
async def test_an_incoherent_lease_keeps_its_claims(
    cluster: Cluster, change: Any, problem: str
) -> None:
    allocation = await leftover(cluster)
    cluster.api.update(LEASES_PATH, allocation.holder.name, change)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert cluster.writes() == []
    assert str(report.lines[0]).startswith(f"lease {allocation.holder.name}: skipped (not verified")
    assert problem in str(report.lines[0])
    assert str(report.lines[1]) == (
        f"claim {allocation.claim_name}: skipped (its Lease is not verified)"
    )


async def test_a_claim_naming_another_holder_is_not_touched(cluster: Cluster) -> None:
    first = await leftover(cluster, 1)
    second = await leftover(cluster, 2)
    lease = cluster.api.get(LEASES_PATH, second.holder.name) or {}

    def adopt(claim: dict[str, Any]) -> None:
        meta = claim["metadata"]
        meta["annotations"][ANN_ATTEMPT] = lease["metadata"]["annotations"][ANN_ATTEMPT]
        meta["ownerReferences"][0].update(name=second.holder.name, uid=lease["metadata"]["uid"])

    cluster.api.update(CLAIMS_PATH, first.claim_name or "", adopt)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert f"lease {second.holder.name}: skipped (not verified: its {ANN_IDENTITY} differs" in (
        report.render()
    )
    assert cluster.claims() == sorted([first.claim_name or "", second.claim_name or ""])
    # The first holder, left without claims, is still cleaned up.
    assert cluster.leases() == [second.holder.name]


async def test_a_claim_owned_by_an_earlier_lease_is_an_orphan(cluster: Cluster) -> None:
    allocation = await leftover(cluster)

    def recreated(lease: dict[str, Any]) -> None:
        lease["metadata"]["uid"] = "recreated"

    cluster.api.update(LEASES_PATH, allocation.holder.name, recreated)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 0
    assert str(report.lines[0]) == f"claim {allocation.claim_name}: deleted"
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_an_unreadable_renewal_counts_as_live(cluster: Cluster) -> None:
    allocation = await leftover(cluster)

    def garbled(lease: dict[str, Any]) -> None:
        lease["spec"]["renewTime"] = "yesterday"

    cluster.api.update(LEASES_PATH, allocation.holder.name, garbled)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert "live with an unreadable renewTime" in str(report.lines[0])
    assert cluster.writes() == []


def _touch(lease: dict[str, Any]) -> None:
    lease["metadata"]["annotations"]["example.com/note"] = "touched"


async def test_an_unrelated_change_while_fencing_is_retried(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    replace = cluster.kube.replace
    touched: list[bool] = []

    async def touched_once(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        if not touched:
            touched.append(True)
            cluster.api.update(LEASES_PATH, allocation.holder.name, _touch)
        return await replace(url_path, body)

    monkeypatch.setattr(cluster.kube, "replace", touched_once)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 0
    assert [m for m, _ in cluster.writes()] == ["PUT", "PUT", "DELETE", "DELETE"]
    assert cluster.claims() == []
    assert cluster.leases() == []


async def test_a_lease_that_keeps_changing_is_left(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    replace = cluster.kube.replace

    async def always_touched(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        cluster.api.update(LEASES_PATH, allocation.holder.name, _touch)
        return await replace(url_path, body)

    monkeypatch.setattr(cluster.kube, "replace", always_touched)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 2
    assert [m for m, _ in cluster.writes()] == ["PUT"] * gc.FENCE_ATTEMPTS
    assert str(report.lines[0]) == (
        f"lease {allocation.holder.name}: skipped (it kept changing while being fenced)"
    )
    assert cluster.claims() == [allocation.claim_name]


async def test_a_lease_deleted_while_fencing_is_gone(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocation = await leftover(cluster)
    replace = cluster.kube.replace

    async def deleted_first(url_path: str, body: dict[str, Any]) -> dict[str, Any]:
        # Kubernetes collects the claims with their owner.
        cluster.api.remove(LEASES_PATH, allocation.holder.name)
        return await replace(url_path, body)

    monkeypatch.setattr(cluster.kube, "replace", deleted_first)
    report = await Collector(cluster.kube, NS).run(run_id=RUN)
    assert report.exit_code == 0
    assert [str(line) for line in report.lines] == [f"lease {allocation.holder.name}: gone"]
    assert cluster.claims() == []


# --- the two entry points ------------------------------------------------------------------


async def test_trialpool_gc_reports_and_exits(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    allocation = await leftover(cluster)
    live = await leftover(cluster, 2, age=1)
    code = await run_gc(_parser().parse_args(["gc", "--run-id", RUN]))
    out = capsys.readouterr().out
    assert code == 2
    assert f"namespace: {NS}" in out
    assert f"claim {allocation.claim_name}: deleted" in out
    assert f"lease {live.holder.name}: skipped (live" in out
    assert cluster.claims() == [live.claim_name]


async def test_trialpool_gc_reports_an_unreadable_kubeconfig(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "missing"))
    assert await run_gc(_parser().parse_args(["gc", "--run-id", RUN])) == 1
    assert "trialpool gc:" in capsys.readouterr().err


async def test_an_api_failure_stops_gc_with_what_was_done(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    allocation = await leftover(cluster)
    cluster.api.fail("DELETE", "/sandboxclaims/", 500, times=100)
    assert await run_gc(_parser().parse_args(["gc", "--run-id", RUN])) == 1
    out, err = capsys.readouterr()
    assert f"lease {allocation.holder.name}: fenced" in out
    assert "trialpool gc: stopped:" in err
    assert cluster.leases() == [allocation.holder.name]
    with pytest.raises(SystemExit) as exc:
        await TrialpoolSandboxEnvironment.cli_cleanup(allocation.claim_name)
    assert exc.value.code == 1
    assert "inspect sandbox cleanup trialpool: stopped:" in capsys.readouterr().err


def test_trialpool_gc_needs_a_run_id() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["gc", "--run-id", ""])
    assert exc.value.code == 2


async def test_inspect_cleanup_limits_itself_to_one_claim(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    first = await leftover(cluster, 1)
    second = await leftover(cluster, 2)
    await TrialpoolSandboxEnvironment.cli_cleanup(first.claim_name)
    assert cluster.claims() == [second.claim_name]
    assert cluster.leases() == [second.holder.name]
    assert f"claim {first.claim_name}: deleted" in capsys.readouterr().out
    with pytest.raises(SystemExit) as exc:
        await TrialpoolSandboxEnvironment.cli_cleanup("tp-unknown-0")
    assert exc.value.code == 2
    assert "not found" in capsys.readouterr().out


async def test_inspect_cleanup_never_overrides_a_live_holder(cluster: Cluster) -> None:
    stale = await leftover(cluster, 1, run="run-a")
    live = await leftover(cluster, 2, run="run-b", age=1)
    with pytest.raises(SystemExit) as exc:
        await TrialpoolSandboxEnvironment.cli_cleanup(None)
    assert exc.value.code == 2
    assert cluster.claims() == [live.claim_name]
    assert stale.claim_name not in cluster.claims()


async def test_the_context_namespace_is_the_default(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    with_ns = await KubeAccess.load(
        config_file=write_kubeconfig(tmp_path / "a", "http://127.0.0.1:1", namespace="team")
    )
    without = await KubeAccess.load(
        config_file=write_kubeconfig(tmp_path / "b", "http://127.0.0.1:1")
    )
    try:
        assert with_ns.namespace == "team"
        assert without.namespace == "default"
    finally:
        await with_ns.aclose()
        await without.aclose()
