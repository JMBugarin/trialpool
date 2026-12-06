"""Holder Leases: one per environment allocation attempt (DESIGN.md, 12.3 and 12.5).

A holder Lease proves that a live driver still owns an allocation. Claims
name it as their (non-controller) owner, so deleting the Lease lets
Kubernetes garbage-collect every claim of the attempt, including one whose
POST lands late. The driver renews the Lease every 10 s by resourceVersion
compare-and-swap; each acknowledged renewal allows dispatch until 30 s after
the renewal request was sent. A watchdog ends authority at that deadline even
while a renewal is still waiting for its answer, and an answer that arrives
after the deadline is refused. GC treats a live Lease as abandoned 45 s after
its ``renewTime``.

Authority, once lost, never comes back. A holder deletes its own Lease only
after a compare-and-swap to ``fenced`` succeeded with authority, and only that
exact version (UID and resourceVersion preconditions); otherwise it leaves the
Lease to GC, since it may now be another worker's.

States, in the ``trialpool.sandbox.users.io/state`` annotation:

* ``live``: renewed by its holder;
* ``released``: the holder has finished and left cleanup to GC;
* ``retained``: cleanup is disabled; the claim stays until its shutdownTime;
* ``debug-live``: a ``trialpool connect`` session holds a retained claim;
* ``fenced``: permanently revoked by GC or by the holder's own rollback.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from trialpool.identity import (
    ANN_ATTEMPT,
    ANN_IDENTITY,
    ANN_INTENDED,
    ANN_RUN,
    ANN_SCOPE,
    ANN_STATE,
    Identity,
)
from trialpool.kubeapi import LEASES, ApiError, ApiUnavailable, KubeApi, path

log = logging.getLogger(__name__)

LEASE_DURATION_S = 40
RENEW_INTERVAL_S = 10.0
#: Dispatch stays allowed this long after an acknowledged renewal was sent.
DISPATCH_WINDOW_S = 30.0
#: GC treats a live Lease as abandoned this long after its renewTime.
GC_GRACE_S = 45.0

LIVE = "live"
RELEASED = "released"
RETAINED = "retained"
DEBUG_LIVE = "debug-live"
FENCED = "fenced"
STATES = (LIVE, RELEASED, RETAINED, DEBUG_LIVE, FENCED)

#: Identifies this driver process in every holderIdentity it writes.
PROCESS_ID = uuid.uuid4().hex

OnLost = Callable[[str], Awaitable[None]]


class HolderLost(Exception):
    """The holder no longer has authority to dispatch."""


def lease_name(token: str) -> str:
    return f"tp-holder-{token}"


def micro_time(moment: datetime.datetime | None = None) -> str:
    """A Kubernetes MicroTime in UTC."""
    moment = moment or datetime.datetime.now(datetime.UTC)
    return moment.astimezone(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_time(value: str) -> datetime.datetime:
    """Parse a Kubernetes Time or MicroTime (RFC 3339, UTC or with an offset)."""
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    moment = datetime.datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise ValueError(f"time without a zone: {value!r}")
    return moment.astimezone(datetime.UTC)


def state_of(lease: dict[str, Any]) -> str:
    return str(((lease.get("metadata") or {}).get("annotations") or {}).get(ANN_STATE, ""))


class Holder:
    """A renewed Lease that gates dispatch for one allocation attempt."""

    def __init__(
        self,
        api: KubeApi,
        namespace: str,
        lease: dict[str, Any],
        *,
        token: str,
        holder_id: str,
        sent_at: float,
        on_lost: OnLost | None = None,
    ) -> None:
        self.api = api
        self.namespace = namespace
        self.token = token
        self.holder_id = holder_id
        self.name = lease["metadata"]["name"]
        self.uid: str = lease["metadata"]["uid"]
        self.on_lost = on_lost
        self._lease = lease
        self._deadline = sent_at + DISPATCH_WINDOW_S
        self._lost: str | None = None
        self._finished = False
        self._lock = asyncio.Lock()
        self._renewer: asyncio.Task[None] | None = None
        self._lost_event = asyncio.Event()

    # --- creation -------------------------------------------------------------

    @classmethod
    async def create(
        cls,
        api: KubeApi,
        namespace: str,
        *,
        identity: Identity,
        token: str,
        scope: str,
        labels: dict[str, str],
        on_lost: OnLost | None = None,
    ) -> Holder:
        """Create the Lease and verify its UID before any claim may be posted."""
        holder_id = f"trialpool/{PROCESS_ID}/{uuid.uuid4().hex}"
        name = lease_name(token)
        now = micro_time()
        body = {
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {
                "name": name,
                "labels": labels,
                "annotations": {
                    ANN_IDENTITY: identity.canonical().decode(),
                    ANN_RUN: identity.run_id,
                    ANN_ATTEMPT: token,
                    ANN_SCOPE: scope,
                    ANN_STATE: LIVE,
                    ANN_INTENDED: "",
                },
            },
            "spec": {
                "holderIdentity": holder_id,
                "leaseDurationSeconds": LEASE_DURATION_S,
                "acquireTime": now,
                "renewTime": now,
            },
        }
        sent = time.monotonic()
        url = path(LEASES, namespace)
        try:
            lease = await api.create(url, body)
        except ApiError as exc:
            if not (exc.transient or exc.already_exists):
                raise
            lease = await api.get(path(LEASES, namespace, name))
        except ApiUnavailable as exc:
            if not exc.sent:
                raise
            lease = await api.get(path(LEASES, namespace, name))
        holder = cls(
            api, namespace, lease, token=token, holder_id=holder_id, sent_at=sent, on_lost=on_lost
        )
        problem = holder._mismatch(lease)
        if problem:
            raise HolderLost(f"Lease {name} is not ours: {problem}")
        return holder

    # --- authority ------------------------------------------------------------

    @property
    def lost(self) -> str | None:
        """Why authority was lost, also when the deadline passed unobserved."""
        if not self._finished:
            self._expire()
        return self._lost

    @property
    def lease(self) -> dict[str, Any]:
        """The last Lease object this holder wrote or verified."""
        return self._lease

    def check(self) -> None:
        """Raise ``HolderLost`` unless dispatch is still allowed."""
        self._expire()
        if self._lost is not None:
            raise HolderLost(self._lost)
        if self._finished:
            raise HolderLost(f"holder Lease {self.name} has finished")

    def observe(self, lease: dict[str, Any]) -> str | None:
        """Lose authority when a Lease read elsewhere no longer proves it (12.5, 12.6)."""
        problem = self._mismatch(lease)
        if problem:
            self._lose(problem)
        return problem

    def _expire(self) -> None:
        """Lose authority for good once the dispatch deadline has passed (12.5)."""
        if self._lost is None and time.monotonic() >= self._deadline:
            self._lose(f"no renewal was acknowledged within {DISPATCH_WINDOW_S:g} s")

    def _lose(self, reason: str) -> None:
        """Give up authority for good."""
        if self._lost is not None:
            return
        self._lost = f"holder Lease {self.name}: {reason}"
        self._lost_event.set()
        log.warning("%s", self._lost)

    def _mismatch(self, lease: dict[str, Any]) -> str | None:
        meta = lease.get("metadata") or {}
        annotations = meta.get("annotations") or {}
        if meta.get("uid") != self.uid:
            return "its UID changed"
        if meta.get("deletionTimestamp"):
            return "it is being deleted"
        if (lease.get("spec") or {}).get("holderIdentity") != self.holder_id:
            return "another holder took it"
        if annotations.get(ANN_ATTEMPT) != self.token:
            return "its attempt token changed"
        if annotations.get(ANN_STATE) != LIVE:
            return f"its state is {annotations.get(ANN_STATE)!r}"
        return None

    # --- compare-and-swap updates --------------------------------------------

    async def _update(
        self, mutate: Callable[[dict[str, Any]], None], *, final: bool = False
    ) -> None:
        """Apply ``mutate`` and a fresh renewTime by compare-and-swap.

        A conflict re-reads the Lease and retries while it is still this
        holder's and live (an earlier write may have landed without its
        answer); a change of holder, state or UID loses authority. A write
        is sent only with authority, and an answer that arrives after the
        dispatch deadline, or after authority was lost meanwhile, is refused:
        it never extends the deadline, and a ``final`` write is then reported
        as ``HolderLost`` although it landed.
        """
        async with self._lock:
            self._expire()
            if self._lost is not None:
                raise HolderLost(self._lost)
            if self._finished:
                raise HolderLost(f"holder Lease {self.name} has finished")
            url = path(LEASES, self.namespace, self.name)
            current = self._lease
            for _ in range(3):
                body = copy.deepcopy(current)
                mutate(body)
                body["spec"]["renewTime"] = micro_time()
                sent = time.monotonic()
                try:
                    updated = await self.api.replace(url, body)
                except ApiError as exc:
                    if exc.not_found:
                        self._lose("the Lease is gone")
                        raise HolderLost(self._lost) from exc
                    if not exc.conflict:
                        raise
                    current = await self.api.get(url)
                    problem = self._mismatch(current)
                    if problem:
                        self._lose(problem)
                        raise HolderLost(self._lost) from exc
                    self._expire()
                    if self._lost is not None:
                        raise HolderLost(self._lost) from exc
                    continue
                # Measured against the deadline from before this write.
                self._expire()
                if final:
                    # The holder leaves the live state on purpose.
                    self._lease = updated
                    self._finished = True
                    if self._lost is not None:
                        raise HolderLost(self._lost)
                    return
                problem = self._mismatch(updated)
                if problem:
                    self._lose(problem)
                    raise HolderLost(self._lost)
                if self._lost is not None:
                    # An answer after loss of authority never reactivates.
                    raise HolderLost(self._lost)
                self._lease = updated
                self._deadline = max(self._deadline, sent + DISPATCH_WINDOW_S)
                return
            raise ApiUnavailable(f"Lease {self.name}: repeated write conflicts", sent=True)

    async def renew(self) -> None:
        await self._update(lambda body: None)

    async def record_intended(self, claim: str) -> None:
        """Record a claim name before its POST, so rollback can find it (12.3, 12.4)."""

        def mutate(body: dict[str, Any]) -> None:
            annotations = body["metadata"].setdefault("annotations", {})
            names = [n for n in annotations.get(ANN_INTENDED, "").split(",") if n]
            if claim not in names:
                names.append(claim)
            annotations[ANN_INTENDED] = ",".join(names)

        await self._update(mutate)

    @property
    def intended(self) -> list[str]:
        annotations = self._lease["metadata"].get("annotations") or {}
        return [n for n in annotations.get(ANN_INTENDED, "").split(",") if n]

    async def transition(self, state: str) -> None:
        """Leave ``live`` for ``released``, ``retained`` or ``fenced``; renewals stop."""
        if state not in (RELEASED, RETAINED, FENCED):
            raise ValueError(f"cannot transition to {state!r}")
        await self.stop()

        def mutate(body: dict[str, Any]) -> None:
            body["metadata"].setdefault("annotations", {})[ANN_STATE] = state

        await self._update(mutate, final=True)

    async def delete(self) -> None:
        """Fence the Lease by compare-and-swap, then delete exactly that version (12.4, 12.5).

        Kubernetes then collects the attempt's remaining claims, also one whose
        POST lands late. Raises ``HolderLost`` without authority: the Lease is
        left to GC. When it changed after the fence, it is left to GC too.
        """
        await self.stop()

        def mutate(body: dict[str, Any]) -> None:
            body["metadata"].setdefault("annotations", {})[ANN_STATE] = FENCED

        await self._update(mutate, final=True)
        version = str(self._lease["metadata"].get("resourceVersion") or "")
        try:
            await self.api.delete(
                path(LEASES, self.namespace, self.name),
                uid=self.uid,
                resource_version=version or None,
            )
        except ApiError as exc:
            if exc.conflict:
                log.info("holder Lease %s changed after it was fenced; left to GC", self.name)
            elif not exc.not_found:
                raise

    # --- background renewal ----------------------------------------------------

    def start(self) -> None:
        """Renew every 10 s until the holder finishes or loses authority."""
        if self._renewer is None:
            self._renewer = asyncio.create_task(self._watch(), name=f"hold {self.name}")

    async def stop(self) -> None:
        task, self._renewer = self._renewer, None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def wait_lost(self) -> str:
        await self._lost_event.wait()
        return self._lost or "lost"

    def _stopped(self) -> bool:
        return self._lost is not None or self._finished

    async def _watch(self) -> None:
        """Enforce the dispatch deadline independently of renewal I/O (12.5).

        Renewals run in their own task, so a renewal still waiting for its
        answer cannot hold authority past the deadline.
        """
        renewals = asyncio.create_task(self._renewals(), name=f"renew {self.name}")
        try:
            while not self._stopped():
                self._expire()
                if self._lost is not None:
                    break
                # Wakes at the deadline as it stands now; a renewal acknowledged
                # meanwhile moves it, and the loop then waits again.
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(max(0.0, self._deadline - time.monotonic())):
                        await self._lost_event.wait()
        finally:
            renewals.cancel()
            try:
                await renewals
            except asyncio.CancelledError:
                pass
            except Exception:
                log.exception("renewing %s failed", self.name)
        if self._lost is not None and self.on_lost is not None:
            try:
                await self.on_lost(self._lost)
            except Exception:
                log.exception("handling the loss of %s failed", self.name)

    async def _renewals(self) -> None:
        next_renewal = time.monotonic() + RENEW_INTERVAL_S
        while True:
            await asyncio.sleep(max(0.0, next_renewal - time.monotonic()))
            next_renewal = time.monotonic() + RENEW_INTERVAL_S
            try:
                await self.renew()
            except HolderLost:
                return
            except (ApiError, ApiUnavailable) as exc:
                # The deadline from the last acknowledged renewal still holds;
                # retry soon rather than after a full interval.
                log.info("renewing %s failed: %s", self.name, exc)
                next_renewal = min(next_renewal, time.monotonic() + 2.0)
