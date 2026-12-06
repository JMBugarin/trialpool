"""Holder Lease authority (DESIGN.md, 12.5).

Authority ends at the dispatch deadline even while a renewal waits for its
answer, an answer that arrives later never restores it, and a holder deletes
its own Lease only after an authority-checked compare-and-swap, and only that
exact version.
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

from tests.unit.kube_fake import FakeApi, write_kubeconfig
from trialpool import holder as holder_mod
from trialpool.holder import FENCED, LIVE, Holder, HolderLost, state_of
from trialpool.identity import Identity, attempt_token
from trialpool.kube import KubeAccess
from trialpool.kubeapi import LEASES, KubeApi, path

NS = "ns"
LEASES_PATH = path(LEASES, NS)

pytestmark = pytest.mark.asyncio


class Clock:
    """``time.monotonic`` for the holder, moved forward by the test."""

    def __init__(self) -> None:
        self.offset = 0.0

    def monotonic(self) -> float:
        return time.monotonic() + self.offset

    def advance(self, seconds: float) -> None:
        self.offset += seconds


@dataclass
class Rig:
    api: FakeApi
    kube: KubeApi

    async def holder(self, **settings: Any) -> Holder:
        identity = Identity("run-1", "eval-1", 1, 1, "default")
        return await Holder.create(
            self.kube,
            NS,
            identity=identity,
            token=attempt_token(),
            scope="scope",
            labels=identity.labels(),
            **settings,
        )

    def lease(self, holder: Holder) -> dict[str, Any] | None:
        return self.api.get(LEASES_PATH, holder.name)

    def writes(self) -> list[str]:
        return [m for m, p in self.api.requests if p.startswith(LEASES_PATH) and m != "GET"]


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[Rig]:
    api = FakeApi()
    server = await api.start()
    access = await KubeAccess.load(config_file=write_kubeconfig(tmp_path, server))
    try:
        yield Rig(api, KubeApi(access, timeout_s=10.0))
    finally:
        await access.aclose()
        await api.close()


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    fake = Clock()
    monkeypatch.setattr(holder_mod, "time", fake)
    return fake


def _take_over(lease: dict[str, Any]) -> None:
    lease["spec"]["holderIdentity"] = "trialpool/another-worker"


# --- the dispatch deadline ---------------------------------------------------------------


async def test_authority_ends_at_the_deadline_while_a_renewal_waits(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(holder_mod, "RENEW_INTERVAL_S", 0.05)
    monkeypatch.setattr(holder_mod, "DISPATCH_WINDOW_S", 1.0)
    lost: list[str] = []
    called = asyncio.Event()

    async def on_lost(reason: str) -> None:
        lost.append(reason)
        called.set()

    renewal = rig.api.hold("PUT", rf"^{LEASES_PATH}/")
    holder = await rig.holder(on_lost=on_lost)
    holder.start()
    try:
        await asyncio.wait_for(renewal.arrived.wait(), 5)
        # The renewal never answers; the watchdog still ends authority (12.5).
        await asyncio.wait_for(called.wait(), 5)
        assert not renewal.release.is_set()
        assert lost == [f"holder Lease {holder.name}: no renewal was acknowledged within 1 s"]
        with pytest.raises(HolderLost, match="no renewal was acknowledged"):
            holder.check()
    finally:
        renewal.release.set()
        await holder.stop()
    # The answer that lands afterwards changes nothing.
    await asyncio.sleep(0.1)
    with pytest.raises(HolderLost):
        holder.check()


async def test_a_late_answer_never_extends_the_deadline(rig: Rig, clock: Clock) -> None:
    holder = await rig.holder()
    renewal = rig.api.hold("PUT", rf"^{LEASES_PATH}/")
    task = asyncio.create_task(holder.renew())
    await asyncio.wait_for(renewal.arrived.wait(), 5)
    # Sent in time, answered after the deadline of the previous renewal.
    clock.advance(holder_mod.DISPATCH_WINDOW_S + 1)
    renewal.release.set()
    with pytest.raises(HolderLost, match="no renewal was acknowledged"):
        await task
    # The write landed, but the holder stays without authority.
    assert rig.writes() == ["POST", "PUT"]
    assert holder.lost is not None
    with pytest.raises(HolderLost):
        holder.check()
    with pytest.raises(HolderLost):
        await holder.renew()
    assert rig.writes() == ["POST", "PUT"]


async def test_an_unobserved_deadline_is_a_loss(rig: Rig, clock: Clock) -> None:
    holder = await rig.holder()
    assert holder.lost is None
    clock.advance(holder_mod.DISPATCH_WINDOW_S)
    assert holder.lost == f"holder Lease {holder.name}: no renewal was acknowledged within 30 s"


async def test_renewals_keep_authority(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(holder_mod, "RENEW_INTERVAL_S", 0.02)
    monkeypatch.setattr(holder_mod, "DISPATCH_WINDOW_S", 3.0)
    holder = await rig.holder()
    holder.start()
    try:
        for _ in range(500):
            if rig.writes().count("PUT") >= 10:
                break
            await asyncio.sleep(0.02)
        assert rig.writes().count("PUT") >= 10
        holder.check()
    finally:
        await holder.stop()


async def test_a_changed_lease_read_elsewhere_ends_authority(rig: Rig) -> None:
    holder = await rig.holder()
    rig.api.update(LEASES_PATH, holder.name, _take_over)
    assert holder.observe(rig.lease(holder) or {}) == "another holder took it"
    with pytest.raises(HolderLost, match="another holder took it"):
        holder.check()


# --- deleting the Lease ----------------------------------------------------------------------


async def test_delete_fences_then_deletes_that_version(rig: Rig) -> None:
    holder = await rig.holder()
    await holder.delete()
    assert rig.lease(holder) is None
    assert rig.writes() == ["POST", "PUT", "DELETE"]
    with pytest.raises(HolderLost, match="has finished"):
        holder.check()


async def test_delete_without_authority_leaves_the_lease(rig: Rig, clock: Clock) -> None:
    holder = await rig.holder()
    clock.advance(holder_mod.DISPATCH_WINDOW_S)
    with pytest.raises(HolderLost):
        await holder.delete()
    assert state_of(rig.lease(holder) or {}) == LIVE
    assert rig.writes() == ["POST"]


async def test_delete_leaves_a_lease_another_holder_took(rig: Rig) -> None:
    holder = await rig.holder()
    # Same UID, another holder: the compare-and-swap conflicts and the re-read
    # shows the change.
    rig.api.update(LEASES_PATH, holder.name, _take_over)
    with pytest.raises(HolderLost, match="another holder took it"):
        await holder.delete()
    lease = rig.lease(holder) or {}
    assert lease["spec"]["holderIdentity"] == "trialpool/another-worker"
    assert state_of(lease) == LIVE
    assert rig.writes() == ["POST", "PUT"]


async def test_delete_leaves_a_lease_changed_after_the_fence(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    holder = await rig.holder()
    delete = rig.kube.delete

    async def taken_first(url_path: str, **options: Any) -> dict[str, Any]:
        rig.api.update(LEASES_PATH, holder.name, _take_over)
        return await delete(url_path, **options)

    monkeypatch.setattr(rig.kube, "delete", taken_first)
    await holder.delete()
    # The delete named the fenced version, so the changed Lease stays for GC.
    lease = rig.lease(holder) or {}
    assert lease["spec"]["holderIdentity"] == "trialpool/another-worker"
    assert state_of(lease) == FENCED


async def test_a_fence_answered_after_the_deadline_is_not_followed_by_a_delete(
    rig: Rig, clock: Clock
) -> None:
    holder = await rig.holder()
    fence = rig.api.hold("PUT", rf"^{LEASES_PATH}/")
    task = asyncio.create_task(holder.delete())
    await asyncio.wait_for(fence.arrived.wait(), 5)
    clock.advance(holder_mod.DISPATCH_WINDOW_S + 1)
    fence.release.set()
    with pytest.raises(HolderLost):
        await task
    # The fence landed; without authority the Lease is left to GC.
    assert state_of(rig.lease(holder) or {}) == FENCED
    assert rig.writes() == ["POST", "PUT"]
