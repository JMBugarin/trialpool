"""Claims, warm evidence, binding, rollback and retirement (DESIGN.md, sections 11 and 12).

One :class:`Allocation` is one environment's allocation attempt:

1. a holder Lease is created and verified (12.3, 12.5);
2. for each attempt slot the intended claim name is recorded on the Lease,
   the warm pool's eligible members are observed (11.2), and the claim is
   posted and reconciled (12.3);
3. the claim is followed to its Sandbox and Pod, the owner chain is
   verified, and warm evidence is classified (11.2, 11.3);
4. the binding record pins the exact objects every later operation checks
   again before it opens a session (12.6).

A failure rolls the attempt back: every recorded claim name is reconciled
and exact owned claim UIDs are deleted, then the Lease if the holder still
has authority (12.4, 12.5).
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import anyio

from trialpool.config import TrialpoolConfig
from trialpool.errors import ConfigurationError, InfraError, PoolMissError
from trialpool.holder import LIVE, RELEASED, RETAINED, Holder, HolderLost, OnLost, state_of
from trialpool.identity import (
    ANN_ATTEMPT,
    ANN_IDENTITY,
    ANN_SCOPE,
    SLOTS,
    Identity,
    attempt_token,
)
from trialpool.kubeapi import (
    CLAIMS,
    LEASES,
    PODS,
    SANDBOXES,
    WARM_POOLS,
    ApiError,
    ApiUnavailable,
    KubeApi,
    path,
)
from trialpool.transport.base import BindingError

log = logging.getLogger(__name__)

CLAIM_API_VERSION = "extensions.agents.x-k8s.io/v1beta1"
LABEL_CLAIM_UID = "agents.x-k8s.io/claim-uid"
LABEL_LAUNCH_TYPE = "agents.x-k8s.io/launch-type"
#: Names a Sandbox's Pod when it differs from the Sandbox name (2.4).
ANN_POD_NAME = "agents.x-k8s.io/pod-name"

#: POST attempts per claim name before the allocation fails (13).
POST_ATTEMPTS = 5
POST_BACKOFF_S = (0.5, 1.0, 2.0, 4.0)
#: Shielded budget for rollback and retirement (12.4, 13).
CLEANUP_S = 30.0
#: Interval between reads while waiting for a claim to bind.
POLL_S = 0.25

WARM, COLD, UNKNOWN = "warm", "cold", "unknown"


# --- object helpers -------------------------------------------------------------


def _meta(obj: dict[str, Any]) -> dict[str, Any]:
    meta: dict[str, Any] = obj.get("metadata") or {}
    return meta


def uid_of(obj: dict[str, Any]) -> str:
    return str(_meta(obj).get("uid") or "")


def deleting(obj: dict[str, Any]) -> bool:
    return bool(_meta(obj).get("deletionTimestamp"))


def controller_ref(obj: dict[str, Any]) -> dict[str, Any] | None:
    for ref in _meta(obj).get("ownerReferences") or []:
        if ref.get("controller") is True:
            return dict(ref)
    return None


def controller_uid(obj: dict[str, Any]) -> str | None:
    ref = controller_ref(obj)
    return None if ref is None else str(ref.get("uid") or "")


def condition(obj: dict[str, Any], kind: str) -> dict[str, Any] | None:
    for entry in (obj.get("status") or {}).get("conditions") or []:
        if entry.get("type") == kind:
            return dict(entry)
    return None


def pod_container(pod: dict[str, Any], container: str | None) -> str | None:
    """The configured container, or the pod's first container."""
    names = [c.get("name") for c in (pod.get("spec") or {}).get("containers") or []]
    if container is None:
        return names[0] if names else None
    return container if container in names else None


def container_working_dir(pod: dict[str, Any], container: str) -> str | None:
    """The container's ``workingDir`` as the template pinned it (section 4)."""
    for entry in (pod.get("spec") or {}).get("containers") or []:
        if entry.get("name") == container:
            value = entry.get("workingDir")
            return value if isinstance(value, str) and value else None
    return None


def container_status(pod: dict[str, Any], container: str) -> dict[str, Any] | None:
    for entry in (pod.get("status") or {}).get("containerStatuses") or []:
        if entry.get("name") == container:
            return dict(entry)
    return None


def pod_eligible(pod: dict[str, Any], container: str | None) -> tuple[str, int] | None:
    """``(containerID, restartCount)`` of a Ready pod with the container running."""
    name = pod_container(pod, container)
    if name is None or deleting(pod):
        return None
    ready = condition(pod, "Ready")
    status = container_status(pod, name)
    if not ready or ready.get("status") != "True" or status is None:
        return None
    if "running" not in (status.get("state") or {}) or not status.get("containerID"):
        return None
    return str(status["containerID"]), int(status.get("restartCount") or 0)


def pod_name_of(sandbox: dict[str, Any]) -> str:
    """The Pod name the controller uses for a Sandbox (2.4)."""
    return str(
        (_meta(sandbox).get("annotations") or {}).get(ANN_POD_NAME) or _meta(sandbox)["name"]
    )


def claim_scope(server: str, namespace: str) -> str:
    """The cluster and namespace recorded on every Lease and claim (12.3, 12.7)."""
    return json.dumps({"server": server, "namespace": namespace}, separators=(",", ":"))


# --- records --------------------------------------------------------------------


@dataclass(frozen=True)
class Observation:
    """Warm-pool members seen eligible before a claim POST (11.2).

    ``eligible`` maps each (Sandbox UID, Pod UID) pair to the container ID and
    restart count observed. ``error`` is set when the observation is missing
    or incomplete; then no pair counts as evidence.
    """

    pool_uid: str
    eligible: dict[tuple[str, str], tuple[str, int]] = field(default_factory=dict)
    error: str | None = None

    @property
    def complete(self) -> bool:
        return self.error is None


@dataclass(frozen=True)
class Evidence:
    """How a claim was served (11.2, 11.3)."""

    provenance: str
    ready_before_claim: bool | None
    pair: tuple[str, str]
    observation: Observation

    @property
    def warm_hit(self) -> bool:
        return self.provenance == WARM and self.ready_before_claim is True

    @property
    def reason(self) -> str | None:
        """The primary reason a verified binding is not a warm hit (11.3)."""
        if self.provenance == COLD:
            return "cold_created"
        if self.provenance != WARM:
            return "provenance_unknown"
        if self.ready_before_claim is None:
            return "readiness_evidence_missing"
        if self.ready_before_claim is False:
            return "not_observed_ready_before_submit"
        return None


@dataclass
class Binding:
    """The exact objects one environment is bound to (12.6)."""

    revision: str | None
    server: str
    namespace: str
    claim_name: str
    claim_uid: str
    attempt: str
    lease_name: str
    lease_uid: str
    sandbox_name: str
    sandbox_uid: str
    pod_name: str
    pod_uid: str
    container: str
    container_id: str
    restart_count: int
    #: The task container's pinned ``workingDir`` (section 4), if any.
    working_dir: str | None = None
    instance: bytes | None = None

    def record(self) -> dict[str, Any]:
        """A JSON-safe copy for logs and connection records."""
        out = {k: v for k, v in self.__dict__.items() if k != "instance"}
        out["instance"] = None if self.instance is None else self.instance.hex()
        return out


@dataclass
class Allocation:
    """One environment's allocation attempt."""

    environment: str
    identity: Identity
    token: str
    holder: Holder
    shutdown_time: str
    #: Claim names recorded on the Lease, in slot order.
    intended: list[str] = field(default_factory=list)
    #: Names whose POST outcome was never resolved.
    unresolved: set[str] = field(default_factory=set)
    claim_name: str | None = None
    claim_uid: str | None = None
    binding: Binding | None = None
    evidence: Evidence | None = None
    #: Set once the allocation has been rolled back or retired.
    finished: str | None = None


# --- the lifecycle -----------------------------------------------------------------


class Lifecycle:
    """Allocates, verifies and retires claims in one namespace."""

    def __init__(
        self,
        api: KubeApi,
        config: TrialpoolConfig,
        *,
        task: str,
        revision: str | None = None,
    ) -> None:
        self.api = api
        self.config = config
        self.namespace = config.namespace
        self.task = task
        self.revision = revision
        self.server = str(api.access.server)
        self.scope = claim_scope(self.server, self.namespace)

    # --- allocation --------------------------------------------------------------

    async def allocate(
        self, environment: str, identity: Identity, *, on_lost: OnLost | None = None
    ) -> Allocation:
        """Claim, bind and verify one environment; roll back on any failure."""
        spec = self.config.environments[environment]
        token = attempt_token()
        try:
            holder = await Holder.create(
                self.api,
                self.namespace,
                identity=identity,
                token=token,
                scope=self.scope,
                labels=identity.labels(),
                on_lost=on_lost,
            )
        except ApiError as exc:
            if exc.transient:
                raise InfraError(
                    f"cannot create the holder Lease: {exc}", phase="claim", kind="api_unavailable"
                ) from exc
            raise ConfigurationError(f"cannot create the holder Lease: {exc}") from exc
        except ApiUnavailable as exc:
            if exc.permanent:
                raise ConfigurationError(f"cannot create the holder Lease: {exc}") from exc
            raise InfraError(
                f"cannot create the holder Lease: {exc}", phase="claim", kind="api_unavailable"
            ) from exc
        except HolderLost as exc:
            raise InfraError(str(exc), phase="claim", kind="holder_lost") from exc
        holder.start()
        shutdown = datetime.datetime.now(datetime.UTC) + datetime.timedelta(
            seconds=self.config.sandbox_lifetime_s
        )
        allocation = Allocation(
            environment=environment,
            identity=identity,
            token=token,
            holder=holder,
            shutdown_time=shutdown.strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        try:
            pool = await self._warm_pool(spec.warm_pool)
            await self._claim(allocation, pool, spec.warm_pool, spec.container)
            await self._bind(allocation, spec.container)
            evidence = allocation.evidence
            if evidence is not None and not evidence.warm_hit and self.config.pool_miss == "error":
                raise PoolMissError(
                    f"environment {environment!r} was not served warm "
                    f"(provenance {evidence.provenance}, reason {evidence.reason})",
                    reason=evidence.reason or "unknown",
                )
        except BaseException:
            await self.rollback(allocation)
            raise
        return allocation

    async def _warm_pool(self, name: str) -> dict[str, Any]:
        try:
            return await self.api.get(path(WARM_POOLS, self.namespace, name))
        except ApiError as exc:
            if exc.not_found:
                raise ConfigurationError(
                    f"SandboxWarmPool {name!r} does not exist in namespace {self.namespace!r}"
                ) from exc
            raise self._claim_error("reading the warm pool", exc) from exc
        except ApiUnavailable as exc:
            raise self._claim_error("reading the warm pool", exc) from exc

    def _claim_error(self, what: str, exc: Exception) -> Exception:
        if (isinstance(exc, ApiError) and not exc.transient) or (
            isinstance(exc, ApiUnavailable) and exc.permanent
        ):
            return ConfigurationError(f"{what} failed: {exc}")
        return InfraError(f"{what} failed: {exc}", phase="claim", kind="api_unavailable")

    async def observe(self, pool: dict[str, Any], container: str | None) -> Observation:
        """List the pool's controller-owned members and their Pods (11.2)."""
        pool_uid = uid_of(pool)
        selector = (pool.get("status") or {}).get("selector") or None
        try:
            sandboxes = await self.api.list_items(
                path(SANDBOXES, self.namespace), label_selector=selector
            )
            members = [s for s in sandboxes if controller_uid(s) == pool_uid and not deleting(s)]
            pods = (
                await self.api.list_items(path(PODS, self.namespace), label_selector=selector)
                if selector and members
                else []
            )
            by_owner: dict[str, list[dict[str, Any]]] = {}
            for pod in pods:
                owner = controller_uid(pod)
                if owner:
                    by_owner.setdefault(owner, []).append(pod)
            eligible: dict[tuple[str, str], tuple[str, int]] = {}
            for sandbox in members:
                candidates = by_owner.get(uid_of(sandbox))
                if candidates is None:
                    try:
                        pod = await self.api.get(path(PODS, self.namespace, pod_name_of(sandbox)))
                    except ApiError as exc:
                        if exc.not_found:
                            continue
                        raise
                    if controller_uid(pod) != uid_of(sandbox):
                        continue
                    candidates = [pod]
                live = [p for p in candidates if not deleting(p)]
                if len(live) != 1:
                    continue
                seen = pod_eligible(live[0], container)
                if seen is not None:
                    eligible[(uid_of(sandbox), uid_of(live[0]))] = seen
            return Observation(pool_uid, eligible)
        except (ApiError, ApiUnavailable) as exc:
            return Observation(pool_uid, error=f"warm-pool observation failed: {exc}")

    def _claim_body(self, allocation: Allocation, name: str, pool: str) -> dict[str, Any]:
        identity = allocation.identity
        holder = allocation.holder
        pod_annotations = identity.pod_annotations(self.task)
        return {
            "apiVersion": CLAIM_API_VERSION,
            "kind": "SandboxClaim",
            "metadata": {
                "name": name,
                "labels": {**self.config.claim_labels, **identity.labels()},
                "annotations": {
                    **pod_annotations,
                    ANN_IDENTITY: identity.canonical().decode(),
                    ANN_ATTEMPT: allocation.token,
                    ANN_SCOPE: self.scope,
                },
                "ownerReferences": [
                    {
                        "apiVersion": "coordination.k8s.io/v1",
                        "kind": "Lease",
                        "name": holder.name,
                        "uid": holder.uid,
                        "controller": False,
                        "blockOwnerDeletion": False,
                    }
                ],
            },
            "spec": {
                "warmPoolRef": {"name": pool},
                "additionalPodMetadata": {
                    "labels": identity.labels(),
                    "annotations": pod_annotations,
                },
                "lifecycle": {
                    "shutdownTime": allocation.shutdown_time,
                    "shutdownPolicy": "Delete",
                },
            },
        }

    def owns(self, allocation: Allocation, claim: dict[str, Any]) -> bool:
        """The exact token, identity and Lease owner prove a claim is this attempt's (12.3)."""
        meta = _meta(claim)
        annotations = meta.get("annotations") or {}
        refs = meta.get("ownerReferences") or []
        return (
            annotations.get(ANN_ATTEMPT) == allocation.token
            and annotations.get(ANN_IDENTITY) == allocation.identity.canonical().decode()
            and len(refs) == 1
            and refs[0].get("kind") == "Lease"
            and refs[0].get("uid") == allocation.holder.uid
        )

    async def _claim(
        self, allocation: Allocation, pool: dict[str, Any], pool_name: str, container: str | None
    ) -> None:
        holder = allocation.holder
        for slot in range(SLOTS):
            name = allocation.identity.claim_name(slot)
            try:
                holder.check()
                await holder.record_intended(name)
            except HolderLost as exc:
                raise InfraError(str(exc), phase="claim", kind="holder_lost") from exc
            except (ApiError, ApiUnavailable) as exc:
                raise self._claim_error("recording the intended claim", exc) from exc
            allocation.intended.append(name)
            observation = await self.observe(pool, container)
            claim = await self._post(
                allocation, name, self._claim_body(allocation, name, pool_name)
            )
            if claim is None:
                log.info("claim %s belongs to another attempt; trying the next slot", name)
                continue
            allocation.claim_name, allocation.claim_uid = name, uid_of(claim)
            allocation.evidence = Evidence(UNKNOWN, None, ("", ""), observation)
            try:
                holder.check()
            except HolderLost as exc:
                raise InfraError(str(exc), phase="claim", kind="holder_lost") from exc
            return
        raise InfraError(
            f"all {SLOTS} claim slots for environment {allocation.environment!r} are taken",
            phase="claim",
            kind="slots_exhausted",
        )

    async def _post(
        self, allocation: Allocation, name: str, body: dict[str, Any]
    ) -> dict[str, Any] | None:
        """POST and reconcile one claim name; ``None`` if another attempt owns it (12.3)."""
        url = path(CLAIMS, self.namespace)
        last: Exception | None = None
        for attempt in range(POST_ATTEMPTS):
            if attempt:
                await anyio.sleep(POST_BACKOFF_S[min(attempt - 1, len(POST_BACKOFF_S) - 1)])
            try:
                allocation.holder.check()
            except HolderLost as exc:
                raise InfraError(str(exc), phase="claim", kind="holder_lost") from exc
            ambiguous = False
            try:
                created = await self.api.create(url, body)
            except ApiError as exc:
                last = exc
                if exc.already_exists:
                    ambiguous = True
                elif exc.transient:
                    ambiguous = True
                    allocation.unresolved.add(name)
                else:
                    raise ConfigurationError(f"the claim {name} was refused: {exc}") from exc
            except ApiUnavailable as exc:
                if exc.permanent:
                    # Nothing was sent, and repeating cannot change that.
                    raise ConfigurationError(f"the claim {name} cannot be created: {exc}") from exc
                last = exc
                if exc.sent:
                    ambiguous = True
                    allocation.unresolved.add(name)
            else:
                allocation.unresolved.discard(name)
                if not self.owns(allocation, created):
                    raise InfraError(
                        f"the created claim {name} does not carry this attempt's identity",
                        phase="claim",
                        kind="owner_mismatch",
                    )
                return created
            if not ambiguous:
                continue
            try:
                current = await self.api.get(path(CLAIMS, self.namespace, name))
            except ApiError as exc:
                last = exc
                if exc.not_found:
                    continue  # retry the same name, token and snapshot
                continue
            except ApiUnavailable as exc:
                last = exc
                continue
            allocation.unresolved.discard(name)
            return current if self.owns(allocation, current) else None
        raise InfraError(
            f"the claim {name} could not be created: {last}", phase="claim", kind="api_unavailable"
        )

    # --- binding ---------------------------------------------------------------------

    async def _bind(self, allocation: Allocation, container: str | None) -> None:
        """Follow the claim to its Sandbox and Pod and verify the chain (11.2, 12.6)."""
        name = allocation.claim_name
        if name is None or allocation.evidence is None:
            raise AssertionError("binding needs a claim and its warm evidence")
        deadline = time.monotonic() + self.config.ready_timeout_s
        claim_url = path(CLAIMS, self.namespace, name)
        sandbox_name = ""
        while True:
            self._holder_ok(allocation, "bind")
            claim = await self._poll(claim_url, deadline, "the claim")
            if claim is not None:
                if uid_of(claim) != allocation.claim_uid or deleting(claim):
                    raise InfraError(
                        f"claim {name} was deleted or replaced while binding",
                        phase="bind",
                        kind="claim_lost",
                    )
                ready = condition(claim, "Ready") or {}
                if ready.get("status") == "False" and ready.get("reason") == "InvalidMetadata":
                    raise ConfigurationError(
                        f"the controller rejected the claim's pod metadata: "
                        f"{ready.get('message', '')}. Allow the label domain "
                        "sandbox.users.io in the allowed-label-domains key of the "
                        "agent-sandbox-config ConfigMap"
                    )
                sandbox_name = str(
                    ((claim.get("status") or {}).get("sandbox") or {}).get("name") or ""
                )
                if ready.get("status") == "True" and sandbox_name:
                    break
            if time.monotonic() >= deadline:
                raise InfraError(
                    f"claim {name} did not bind within {self.config.ready_timeout_s:g} s",
                    phase="bind",
                    kind="bind_timeout",
                )
            await anyio.sleep(POLL_S)
        sandbox = await self._get_until(path(SANDBOXES, self.namespace, sandbox_name), deadline)
        problem = self._sandbox_problem(sandbox, allocation.claim_uid or "")
        if problem:
            raise InfraError(f"claim {name}: {problem}", phase="bind", kind="owner_mismatch")
        launch = (_meta(sandbox).get("labels") or {}).get(LABEL_LAUNCH_TYPE)
        provenance = launch if launch in (WARM, COLD) else UNKNOWN
        pod, seen = await self._ready_pod(sandbox, container, deadline, allocation)
        pair = (uid_of(sandbox), uid_of(pod))
        observation = allocation.evidence.observation
        ready_before: bool | None = None
        if observation.complete:
            ready_before = pair in observation.eligible
        if ready_before and observation.eligible[pair] != seen:
            raise InfraError(
                f"claim {name}: the container of pod {_meta(pod)['name']} changed since it "
                "was observed in the warm pool",
                phase="bind",
                kind="owner_mismatch",
            )
        if seen[1] != 0:
            raise InfraError(
                f"claim {name}: the task container has restarted ({seen[1]} times)",
                phase="bind",
                kind="container_restarted",
            )
        allocation.evidence = Evidence(provenance, ready_before, pair, observation)
        holder = allocation.holder
        bound_container = pod_container(pod, container) or ""
        allocation.binding = Binding(
            revision=self.revision,
            server=self.server,
            namespace=self.namespace,
            claim_name=name,
            claim_uid=allocation.claim_uid or "",
            attempt=allocation.token,
            lease_name=holder.name,
            lease_uid=holder.uid,
            sandbox_name=sandbox_name,
            sandbox_uid=pair[0],
            pod_name=str(_meta(pod)["name"]),
            pod_uid=pair[1],
            container=bound_container,
            container_id=seen[0],
            restart_count=seen[1],
            working_dir=container_working_dir(pod, bound_container),
        )

    def _holder_ok(self, allocation: Allocation, phase: str) -> None:
        try:
            allocation.holder.check()
        except HolderLost as exc:
            raise InfraError(
                str(exc), phase="bind" if phase == "bind" else "claim", kind="holder_lost"
            ) from exc

    async def _poll(self, url: str, deadline: float, what: str) -> dict[str, Any] | None:
        """GET ``url``; ``None`` on a transient failure while time remains."""
        try:
            return await self.api.get(url)
        except ApiError as exc:
            if exc.not_found:
                raise InfraError(
                    f"{what} disappeared while binding", phase="bind", kind="claim_lost"
                ) from exc
            if exc.transient and time.monotonic() < deadline:
                return None
            raise InfraError(
                f"reading {what} failed: {exc}", phase="bind", kind="api_unavailable"
            ) from exc
        except ApiUnavailable as exc:
            if time.monotonic() < deadline:
                return None
            raise InfraError(
                f"reading {what} failed: {exc}", phase="bind", kind="api_unavailable"
            ) from exc

    async def _get_until(self, url: str, deadline: float) -> dict[str, Any]:
        while True:
            obj = await self._poll(url, deadline, "the bound Sandbox")
            if obj is not None:
                return obj
            await anyio.sleep(POLL_S)

    @staticmethod
    def _sandbox_problem(sandbox: dict[str, Any], claim_uid: str) -> str | None:
        ref = controller_ref(sandbox)
        if ref is None or ref.get("kind") != "SandboxClaim" or ref.get("uid") != claim_uid:
            return "the bound Sandbox is not controlled by this claim"
        if (_meta(sandbox).get("labels") or {}).get(LABEL_CLAIM_UID) != claim_uid:
            return "the bound Sandbox's claim-uid label does not match"
        if deleting(sandbox):
            return "the bound Sandbox is being deleted"
        return None

    async def _ready_pod(
        self,
        sandbox: dict[str, Any],
        container: str | None,
        deadline: float,
        allocation: Allocation,
    ) -> tuple[dict[str, Any], tuple[str, int]]:
        """The Sandbox's non-deleting Pod once Ready with the container running."""
        sandbox_uid = uid_of(sandbox)
        url = path(PODS, self.namespace, pod_name_of(sandbox))
        while True:
            self._holder_ok(allocation, "bind")
            try:
                pod: dict[str, Any] | None = await self.api.get(url)
            except ApiError as exc:
                if not (exc.not_found or exc.transient):
                    raise InfraError(
                        f"reading the pod failed: {exc}", phase="bind", kind="api_unavailable"
                    ) from exc
                pod = None
            except ApiUnavailable:
                pod = None
            if pod is not None:
                if controller_uid(pod) != sandbox_uid:
                    raise InfraError(
                        f"pod {_meta(pod).get('name')} is not controlled by the bound Sandbox",
                        phase="bind",
                        kind="owner_mismatch",
                    )
                if pod_container(pod, container) is None:
                    raise ConfigurationError(
                        f"pod {_meta(pod).get('name')} has no container {container!r}"
                    )
                seen = pod_eligible(pod, container)
                if seen is not None:
                    return pod, seen
                name = pod_container(pod, container) or ""
                status = container_status(pod, name) or {}
                if "terminated" in (status.get("state") or {}):
                    raise InfraError(
                        f"the task container of pod {_meta(pod).get('name')} ended",
                        phase="bind",
                        kind="container_ended",
                    )
            if time.monotonic() >= deadline:
                raise InfraError(
                    f"the pod of Sandbox {_meta(sandbox).get('name')} was not ready in time",
                    phase="bind",
                    kind="bind_timeout",
                )
            await anyio.sleep(POLL_S)

    # --- pre-I/O checks ------------------------------------------------------------------

    async def verify(self, allocation: Allocation) -> None:
        """Check the stored owner chain, Lease and container against the API (12.6).

        Raises ``BindingError``: with ``fence`` for a definite mismatch, and
        without it (retryable) when the API could not be read.
        """
        binding = allocation.binding
        if binding is None or allocation.finished is not None:
            raise BindingError("the environment has no active binding", kind="unbound")
        try:
            allocation.holder.check()
        except HolderLost as exc:
            raise BindingError(str(exc), kind="binding") from exc
        ns = self.namespace
        try:
            claim, sandbox, pod, lease = await asyncio.gather(
                self.api.get(path(CLAIMS, ns, binding.claim_name)),
                self.api.get(path(SANDBOXES, ns, binding.sandbox_name)),
                self.api.get(path(PODS, ns, binding.pod_name)),
                self.api.get(path(LEASES, ns, binding.lease_name)),
            )
        except ApiError as exc:
            if exc.not_found:
                raise BindingError(f"a bound object is gone: {exc}") from exc
            raise BindingError(
                f"cannot verify the binding: {exc}",
                kind="connect",
                fence=False,
                retryable=exc.transient,
            ) from exc
        except ApiUnavailable as exc:
            raise BindingError(
                f"cannot verify the binding: {exc}", kind="connect", fence=False, retryable=True
            ) from exc
        holder = allocation.holder
        # A Lease that no longer proves this holder ends its authority (12.5).
        holder.observe(lease)
        problem = binding_problem(binding, claim, sandbox, pod, lease, holder.holder_id)
        if problem:
            raise BindingError(f"binding check failed: {problem}")
        try:
            # The deadline may have passed while the objects were read.
            holder.check()
        except HolderLost as exc:
            raise BindingError(str(exc), kind="binding") from exc

    # --- rollback and retirement -----------------------------------------------------------

    async def rollback(self, allocation: Allocation) -> None:
        """Delete every owned claim the attempt may have created, then its Lease (12.4)."""
        if allocation.finished is not None:
            return
        allocation.finished = "rolled back"
        with anyio.CancelScope(shield=True):
            try:
                with anyio.move_on_after(CLEANUP_S) as scope:
                    await self._roll_back(allocation)
                if scope.cancelled_caught:
                    log.error(
                        "rolling back %s did not finish within %g s",
                        allocation.environment,
                        CLEANUP_S,
                    )
            finally:
                # Renewals end either way, so GC can take over (12.7).
                await allocation.holder.stop()

    async def _roll_back(self, allocation: Allocation) -> None:
        """Reconcile every recorded claim name and delete the owned ones (12.4).

        An ambiguous POST that still reads as missing may land later; deleting
        the Lease, which every finish with authority does, lets Kubernetes
        collect it.
        """
        failures: list[str] = []
        names = list(dict.fromkeys(allocation.intended + allocation.holder.intended))
        for name in names:
            url = path(CLAIMS, self.namespace, name)
            try:
                claim = await self.api.get(url)
            except ApiError as exc:
                if exc.not_found:
                    continue
                failures.append(f"{name}: {exc}")
                continue
            except ApiUnavailable as exc:
                failures.append(f"{name}: {exc}")
                continue
            if not self.owns(allocation, claim):
                continue
            try:
                await self.api.delete(url, uid=uid_of(claim))
            except ApiError as exc:
                if not (exc.not_found or exc.conflict):
                    failures.append(f"{name}: {exc}")
            except ApiUnavailable as exc:
                failures.append(f"{name}: {exc}")
        await self._finish_holder(allocation, failures)

    async def retire(
        self, allocation: Allocation, *, cleanup: bool = True, wait_pod: bool = False
    ) -> None:
        """End an allocation: delete its claim and Lease, or keep it retained (12.5).

        ``wait_pod`` waits for the bound Pod UID to disappear, as retiring an
        unverified sandbox requires.
        """
        if allocation.finished is not None:
            return
        holder = allocation.holder
        allocation.finished = "retained" if not cleanup and holder.lost is None else "retired"
        with anyio.CancelScope(shield=True):
            try:
                with anyio.move_on_after(CLEANUP_S) as scope:
                    if allocation.finished == "retained":
                        try:
                            await holder.transition(RETAINED)
                        except (HolderLost, ApiError, ApiUnavailable) as exc:
                            log.warning("could not mark %s retained: %s", holder.name, exc)
                    else:
                        await self._retire(allocation, wait_pod=wait_pod)
                if scope.cancelled_caught:
                    log.error(
                        "retiring %s did not finish within %g s", allocation.environment, CLEANUP_S
                    )
            finally:
                # Renewals end either way, so GC can take over (12.7).
                await holder.stop()

    async def _retire(self, allocation: Allocation, *, wait_pod: bool) -> None:
        failures: list[str] = []
        if allocation.claim_name and allocation.claim_uid:
            url = path(CLAIMS, self.namespace, allocation.claim_name)
            try:
                await self.api.delete(url, uid=allocation.claim_uid)
            except ApiError as exc:
                if not (exc.not_found or exc.conflict):
                    failures.append(str(exc))
            except ApiUnavailable as exc:
                failures.append(str(exc))
        if wait_pod and allocation.binding is not None and not failures:
            await self._wait_pod_gone(allocation.binding)
        await self._finish_holder(allocation, failures)

    async def _wait_pod_gone(self, binding: Binding) -> None:
        url = path(PODS, self.namespace, binding.pod_name)
        while True:
            try:
                pod = await self.api.get(url)
            except ApiError as exc:
                if exc.not_found:
                    return
                pod = None
            except ApiUnavailable:
                pod = None
            if pod is not None and uid_of(pod) != binding.pod_uid:
                return
            await anyio.sleep(POLL_S * 4)

    async def _finish_holder(self, allocation: Allocation, failures: list[str]) -> None:
        """Release or delete the Lease, each only by an authority-checked CAS (12.5)."""
        holder = allocation.holder
        try:
            if failures:
                log.error(
                    "cleanup of %s left claims for GC and expiry: %s",
                    allocation.environment,
                    "; ".join(failures),
                )
                await holder.transition(RELEASED)
            else:
                await holder.delete()
        except HolderLost as exc:
            # Without authority the Lease may be another worker's (12.5): GC takes it.
            await holder.stop()
            log.info("leaving holder Lease %s to GC: %s", holder.name, exc)
        except (ApiError, ApiUnavailable) as exc:
            await holder.stop()
            log.warning("could not finish holder Lease %s: %s", holder.name, exc)


def binding_problem(
    binding: Binding,
    claim: dict[str, Any],
    sandbox: dict[str, Any],
    pod: dict[str, Any],
    lease: dict[str, Any],
    holder_id: str,
) -> str | None:
    """What, if anything, no longer matches the binding record (12.6)."""
    if uid_of(claim) != binding.claim_uid or deleting(claim):
        return "the claim was deleted or replaced"
    refs = _meta(claim).get("ownerReferences") or []
    if [r.get("uid") for r in refs] != [binding.lease_uid]:
        return "the claim's owner changed"
    if (_meta(claim).get("annotations") or {}).get(ANN_ATTEMPT) != binding.attempt:
        return "the claim's attempt token changed"
    if uid_of(sandbox) != binding.sandbox_uid:
        return "the Sandbox was replaced"
    problem = Lifecycle._sandbox_problem(sandbox, binding.claim_uid)
    if problem:
        return problem
    if uid_of(pod) != binding.pod_uid or deleting(pod):
        return "the pod was deleted or replaced"
    if controller_uid(pod) != binding.sandbox_uid:
        return "the pod is not controlled by the bound Sandbox"
    status = container_status(pod, binding.container) or {}
    if "running" not in (status.get("state") or {}):
        return f"container {binding.container} is not running"
    if status.get("containerID") != binding.container_id:
        return f"container {binding.container} was replaced"
    if int(status.get("restartCount") or 0) != binding.restart_count:
        return f"container {binding.container} restarted"
    if uid_of(lease) != binding.lease_uid or deleting(lease):
        return "the holder Lease was deleted or replaced"
    if (lease.get("spec") or {}).get("holderIdentity") != holder_id or state_of(lease) != LIVE:
        return "the holder Lease is no longer held"
    return None
