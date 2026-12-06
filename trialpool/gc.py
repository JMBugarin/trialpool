"""Cleanup of claims and holder Leases left behind (DESIGN.md, 12.7).

``trialpool gc --run-id RUN`` and ``inspect sandbox cleanup trialpool [ID]``
select managed objects by the hashed run label (or its presence), then act
only on objects that prove to be coherent Trialpool objects of this cluster
and namespace: a parsable identity whose run annotation, labels and claim
name all derive from it, an attempt token, the recorded scope, and for a
claim exactly one owner, its holder Lease, by name and UID.

Objects are grouped by holder generation (one Lease name and the claims that
name it as owner). A generation whose Lease is live or debug-live and was
renewed within the last 45 s is skipped unless forced. Otherwise the Lease
is first fenced for good by compare-and-swap on its resourceVersion and UID;
a conflict re-reads it and checks identity and liveness again. Each claim is
read again and deleted only with its UID and owner unchanged, and the
fenced Lease is deleted last (UID and resourceVersion preconditions), so a
delayed POST still names a missing owner.

Deleting a Lease lets Kubernetes collect every object that names it as
owner, so GC lists every claim of the namespace, not only selected ones,
and deletes a Lease only when each claim that names it was verified and
deleted. Otherwise the fenced Lease is kept and the pass exits 2: a claim
that changed, failed verification, or lacks the run label stays.
A claim whose owner Lease (by UID) no longer exists is deleted with the
same checks: no worker can recreate that UID.
"""

from __future__ import annotations

import copy
import datetime
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from trialpool.errors import ConfigurationError
from trialpool.holder import (
    DEBUG_LIVE,
    FENCED,
    GC_GRACE_S,
    LIVE,
    STATES,
    lease_name,
    parse_time,
    state_of,
)
from trialpool.identity import (
    ANN_ATTEMPT,
    ANN_IDENTITY,
    ANN_RUN,
    ANN_SCOPE,
    ANN_STATE,
    LABEL_RUN,
    SLOTS,
    Identity,
    run_label,
)
from trialpool.kube import KubeAccess
from trialpool.kubeapi import CLAIMS, LEASES, ApiError, ApiUnavailable, KubeApi, path
from trialpool.lifecycle import claim_scope

_TOKEN = re.compile(r"[0-9a-f]{32}")
#: Compare-and-swap attempts on a Lease before GC leaves it.
FENCE_ATTEMPTS = 3


@dataclass(frozen=True)
class Line:
    """One object and what GC did with it."""

    kind: str
    name: str
    action: str
    detail: str = ""

    def __str__(self) -> str:
        detail = f" ({self.detail})" if self.detail else ""
        return f"{self.kind} {self.name}: {self.action}{detail}"


@dataclass
class Report:
    server: str
    namespace: str
    lines: list[Line] = field(default_factory=list)
    #: Holders left alone because they are live or could not be verified.
    blocked: int = 0

    @property
    def exit_code(self) -> int:
        """2 when live or unverifiable holders prevent a full cleanup (12.7)."""
        return 2 if self.blocked else 0

    def render(self) -> str:
        head = [f"server: {self.server}", f"namespace: {self.namespace}"]
        if not self.lines:
            head.append("no Trialpool objects selected")
        return "\n".join(head + [str(line) for line in self.lines])


@dataclass
class _Generation:
    """One holder Lease name and the claims that name it as their owner."""

    name: str
    lease: dict[str, Any] | None = None
    claims: list[dict[str, Any]] = field(default_factory=list)


def _meta(obj: dict[str, Any]) -> dict[str, Any]:
    return obj.get("metadata") or {}


def _annotations(obj: dict[str, Any]) -> dict[str, str]:
    return _meta(obj).get("annotations") or {}


def _uid(obj: dict[str, Any]) -> str:
    return str(_meta(obj).get("uid") or "")


def _identity(obj: dict[str, Any], scope: str, run_id: str | None) -> tuple[Identity | None, str]:
    """The object's identity, or why it is not a coherent Trialpool object."""
    annotations = _annotations(obj)
    labels = _meta(obj).get("labels") or {}
    try:
        identity = Identity.parse(annotations.get(ANN_IDENTITY) or "")
    except (ValueError, TypeError):
        return None, "it carries no Trialpool identity"
    if annotations.get(ANN_RUN) != identity.run_id:
        return None, "its run annotation does not match its identity"
    if run_id is not None and identity.run_id != run_id:
        return None, "it belongs to another run"
    if annotations.get(ANN_SCOPE) != scope:
        return None, "it was recorded for another cluster or namespace"
    if not _TOKEN.fullmatch(annotations.get(ANN_ATTEMPT) or ""):
        return None, "it has no attempt token"
    for key, value in identity.labels().items():
        if labels.get(key) != value:
            return None, f"its label {key} does not match its identity"
    return identity, ""


def claim_problem(claim: dict[str, Any], scope: str, run_id: str | None) -> str | None:
    """Why ``claim`` is not a coherent managed claim, or None."""
    identity, problem = _identity(claim, scope, run_id)
    if identity is None:
        return problem
    if _meta(claim).get("name") not in {identity.claim_name(slot) for slot in range(SLOTS)}:
        return "its name is not derived from its identity"
    refs = _meta(claim).get("ownerReferences") or []
    owner = refs[0] if len(refs) == 1 else {}
    if not (
        owner.get("apiVersion") == "coordination.k8s.io/v1"
        and owner.get("kind") == "Lease"
        and owner.get("name") == lease_name(_annotations(claim)[ANN_ATTEMPT])
        and owner.get("uid")
    ):
        return "it is not owned by exactly its holder Lease"
    return None


def lease_problem(lease: dict[str, Any], scope: str, run_id: str | None) -> str | None:
    """Why ``lease`` is not a coherent holder Lease, or None."""
    identity, problem = _identity(lease, scope, run_id)
    if identity is None:
        return problem
    if _meta(lease).get("name") != lease_name(_annotations(lease)[ANN_ATTEMPT]):
        return "its name does not match its attempt token"
    if state_of(lease) not in STATES:
        return f"its state {state_of(lease)!r} is not a holder state"
    return None


def _owner_uid(claim: dict[str, Any]) -> str:
    return str((_meta(claim).get("ownerReferences") or [{}])[0].get("uid") or "")


def _lease_owners(obj: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        ref
        for ref in _meta(obj).get("ownerReferences") or []
        if ref.get("kind") == "Lease" and ref.get("apiVersion") == "coordination.k8s.io/v1"
    ]


def _lease_owner_uids(obj: dict[str, Any]) -> set[str]:
    """The UIDs of every Lease ``obj`` names as an owner."""
    return {str(ref["uid"]) for ref in _lease_owners(obj) if ref.get("uid")}


def _pair_problem(lease: dict[str, Any], claim: dict[str, Any]) -> str | None:
    if _uid(lease) != _owner_uid(claim):
        return "its owner UID is not the Lease's"
    for key in (ANN_IDENTITY, ANN_ATTEMPT):
        if _annotations(lease).get(key) != _annotations(claim).get(key):
            return f"its {key} differs from its Lease's"
    return None


class Collector:
    """One GC pass over a namespace (12.7)."""

    def __init__(
        self,
        api: KubeApi,
        namespace: str,
        *,
        force: bool = False,
        dry_run: bool = False,
        now: Callable[[], datetime.datetime] | None = None,
    ) -> None:
        self.api = api
        self.namespace = namespace
        self.force = force
        self.dry_run = dry_run
        self.now = now or (lambda: datetime.datetime.now(datetime.UTC))
        self.server = str(api.access.server)
        self.scope = claim_scope(self.server, namespace)
        self.report = Report(self.server, namespace)
        self.run_id: str | None = None
        #: Every listed claim that names a Lease UID as owner, selected or not.
        self._dependents: dict[str, list[dict[str, Any]]] = {}
        #: Claim UIDs already reported as skipped.
        self._reported: set[str] = set()

    # --- selection -------------------------------------------------------------------

    async def run(self, *, run_id: str | None = None, claim: str | None = None) -> Report:
        """Clean up one run's objects, every managed object, or one claim's generation."""
        self.run_id = run_id
        selector = f"{LABEL_RUN}={run_label(run_id)}" if run_id is not None else LABEL_RUN
        # Claims first: a holder Lease always exists before its claims (12.3). All
        # claims, since a Lease's dependents may lack the run label.
        every = await self.api.list_items(path(CLAIMS, self.namespace))
        leases = await self.api.list_items(path(LEASES, self.namespace), label_selector=selector)
        for item in every:
            for uid in _lease_owner_uids(item):
                self._dependents.setdefault(uid, []).append(item)
        selected = [c for c in every if self._selected(c)]
        if claim is not None:
            target = next((c for c in selected if _meta(c).get("name") == claim), None)
            if target is None:
                self._line("claim", claim, "not found", "no managed claim of that name")
                self.report.blocked += 1
                return self.report
            problem = claim_problem(target, self.scope, run_id)
            if problem:
                self._unverified("claim", claim, problem, target)
                return self.report
            # The whole holder generation: its other claims are verified too.
            owner_name = _meta(target)["ownerReferences"][0]["name"]
            selected = [
                c for c in selected if any(r.get("name") == owner_name for r in _lease_owners(c))
            ]
        generations: dict[str, _Generation] = {}
        for item in selected:
            name = str(_meta(item).get("name"))
            problem = claim_problem(item, self.scope, run_id)
            if problem:
                self._unverified("claim", name, problem, item)
                continue
            owner = _meta(item)["ownerReferences"][0]
            generation = generations.setdefault(owner["name"], _Generation(owner["name"]))
            generation.claims.append(item)
        for item in leases:
            name = str(_meta(item).get("name"))
            if claim is not None and name not in generations:
                continue
            generation = generations.setdefault(name, _Generation(name))
            generation.lease = item
        for generation in generations.values():
            await self._generation(generation)
        return self.report

    # --- one generation ---------------------------------------------------------------

    async def _generation(self, generation: _Generation) -> None:
        lease = generation.lease
        if lease is None and generation.claims:
            # Not listed: confirm directly, since the claims name it.
            lease = await self._read_lease(generation.name)
        uid = _uid(lease) if lease is not None else None
        # Claims whose owner, by UID, is gone: no worker can recreate that UID.
        await self._orphans([c for c in generation.claims if _owner_uid(c) != uid])
        claims = [c for c in generation.claims if _owner_uid(c) == uid]
        if lease is None:
            return
        problem = lease_problem(lease, self.scope, self.run_id)
        if problem is None:
            problem = next((p for p in (_pair_problem(lease, c) for c in claims) if p), None)
        if problem:
            self._unverified("lease", generation.name, problem)
            for claim in claims:
                self._line("claim", _meta(claim)["name"], "skipped", "its Lease is not verified")
            return
        busy = self._liveness(lease)
        if busy:
            self.report.blocked += 1
            self._line("lease", generation.name, "skipped", f"{busy}; --force fences it")
            for claim in claims:
                self._line("claim", _meta(claim)["name"], "skipped", "its holder is live")
            return
        fenced = await self._fence(generation.name, lease)
        if fenced is None:
            return
        swept = [await self._delete_claim(claim, owner_uid=_uid(fenced)) for claim in claims]
        others = self._other_dependents(_uid(fenced), claims)
        if not all(swept) or others:
            # Deleting the owner would let Kubernetes collect a claim GC did not
            # verify; the fenced Lease stays for the next pass.
            for item in others:
                problem = claim_problem(item, self.scope, self.run_id)
                self._unverified(
                    "claim", str(_meta(item).get("name")), problem or "not selected", item
                )
            action = "would keep" if self.dry_run else "kept"
            self._line("lease", generation.name, action, "fenced; a claim of it was skipped")
            return
        await self._delete(
            "lease",
            generation.name,
            path(LEASES, self.namespace),
            _uid(fenced),
            resource_version=str(_meta(fenced).get("resourceVersion") or "") or None,
        )

    def _other_dependents(
        self, lease_uid: str, claims: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Listed claims naming the Lease as owner that this generation did not verify."""
        verified = {_uid(c) for c in claims}
        return [
            item
            for item in self._dependents.get(lease_uid, [])
            if _uid(item) not in verified and not _meta(item).get("deletionTimestamp")
        ]

    def _selected(self, claim: dict[str, Any]) -> bool:
        """The run-label prefilter: this run's label, or any run label."""
        labels = _meta(claim).get("labels") or {}
        if self.run_id is None:
            return LABEL_RUN in labels
        return labels.get(LABEL_RUN) == run_label(self.run_id)

    async def _read_lease(self, name: str) -> dict[str, Any] | None:
        try:
            return await self.api.get(path(LEASES, self.namespace, name))
        except ApiError as exc:
            if exc.not_found:
                return None
            raise

    def _liveness(self, lease: dict[str, Any]) -> str | None:
        """Why the holder may still be active, or None when GC may take it (12.5)."""
        state = state_of(lease)
        if state not in (LIVE, DEBUG_LIVE) or self.force:
            return None
        raw = (lease.get("spec") or {}).get("renewTime")
        try:
            renewed = parse_time(str(raw))
        except ValueError:
            return f"{state} with an unreadable renewTime"
        age = (self.now() - renewed).total_seconds()
        if age < GC_GRACE_S:
            return f"{state}, renewed {max(age, 0.0):.0f} s ago"
        return None

    async def _fence(self, name: str, lease: dict[str, Any]) -> dict[str, Any] | None:
        """Make the Lease ``fenced`` for good by compare-and-swap (12.7)."""
        url = path(LEASES, self.namespace, name)
        uid = _uid(lease)
        for _ in range(FENCE_ATTEMPTS):
            if state_of(lease) == FENCED:
                return lease
            if self.dry_run:
                self._line("lease", name, "would fence", state_of(lease))
                return lease
            body = copy.deepcopy(lease)
            body["metadata"].setdefault("annotations", {})[ANN_STATE] = FENCED
            try:
                fenced = await self.api.replace(url, body)
            except ApiError as exc:
                if not exc.conflict and not exc.not_found:
                    raise
                if exc.not_found:
                    self._line("lease", name, "gone")
                    return None
                current = await self._read_lease(name)
                if current is None or _uid(current) != uid:
                    self._line("lease", name, "gone", "deleted or replaced while fencing")
                    return None
                problem = lease_problem(current, self.scope, self.run_id)
                busy = self._liveness(current)
                if problem or busy:
                    self.report.blocked += 1
                    self._line("lease", name, "skipped", problem or f"{busy}; --force fences it")
                    return None
                lease = current
                continue
            self._line("lease", name, "fenced", state_of(lease))
            return fenced
        self.report.blocked += 1
        self._line("lease", name, "skipped", "it kept changing while being fenced")
        return None

    async def _orphans(self, claims: list[dict[str, Any]]) -> None:
        """Claims whose owner Lease, by UID, no longer exists (12.7)."""
        for claim in claims:
            await self._delete_claim(claim, owner_uid=_owner_uid(claim))

    async def _delete_claim(self, claim: dict[str, Any], *, owner_uid: str) -> bool:
        """Delete a selected claim if it is unchanged; False when it was skipped."""
        name = str(_meta(claim)["name"])
        url = path(CLAIMS, self.namespace, name)
        try:
            current = await self.api.get(url)
        except ApiError as exc:
            if exc.not_found:
                self._line("claim", name, "gone")
                return True
            raise
        if (
            _uid(current) != _uid(claim)
            or claim_problem(current, self.scope, self.run_id)
            or _owner_uid(current) != owner_uid
        ):
            self.report.blocked += 1
            self._line("claim", name, "skipped", "it changed since it was selected")
            return False
        return await self._delete("claim", name, path(CLAIMS, self.namespace), _uid(current))

    async def _delete(
        self,
        kind: str,
        name: str,
        collection: str,
        uid: str,
        *,
        resource_version: str | None = None,
    ) -> bool:
        """Delete by name and UID (and resourceVersion); False when it changed meanwhile."""
        if self.dry_run:
            self._line(kind, name, "would delete")
            return True
        try:
            await self.api.delete(
                f"{collection}/{name}", uid=uid, resource_version=resource_version
            )
        except ApiError as exc:
            if exc.not_found:
                self._line(kind, name, "gone")
                return True
            if exc.conflict:
                self.report.blocked += 1
                what = "changed" if resource_version else "replaced"
                self._line(kind, name, "skipped", f"{what} before it was deleted")
                return False
            raise
        self._line(kind, name, "deleted")
        return True

    # --- reporting -------------------------------------------------------------------

    def _line(self, kind: str, name: str, action: str, detail: str = "") -> None:
        self.report.lines.append(Line(kind, name, action, detail))

    def _unverified(
        self, kind: str, name: str, problem: str, obj: dict[str, Any] | None = None
    ) -> None:
        """Report an object GC leaves alone, each claim once."""
        if obj is not None:
            if _uid(obj) in self._reported:
                return
            self._reported.add(_uid(obj))
        self.report.blocked += 1
        self._line(kind, name, "skipped", f"not verified: {problem}")


async def collect(
    prog: str,
    *,
    context: str | None = None,
    namespace: str | None = None,
    run_id: str | None = None,
    claim: str | None = None,
    force: bool = False,
    dry_run: bool = False,
) -> int:
    """One pass for a command line; prints the report and returns the exit code.

    0: everything selected was cleaned up; 2: live or unverifiable holders were
    left alone (or ``claim`` was not found); 1: the kubeconfig or the API
    server failed, after printing what was done until then.
    """
    try:
        access = await KubeAccess.load(context)
    except ConfigurationError as exc:
        print(f"{prog}: {exc}", file=sys.stderr)
        return 1
    try:
        collector = Collector(
            KubeApi(access), namespace or access.namespace, force=force, dry_run=dry_run
        )
        try:
            await collector.run(run_id=run_id, claim=claim)
        except (ApiError, ApiUnavailable) as exc:
            print(collector.report.render())
            print(f"{prog}: stopped: {exc}", file=sys.stderr)
            return 1
    finally:
        await access.aclose()
    print(collector.report.render())
    return collector.report.exit_code
