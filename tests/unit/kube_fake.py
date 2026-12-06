"""An in-memory Kubernetes API for lifecycle tests.

It serves what :mod:`trialpool.kubeapi` sends: namespaced GET, LIST with
equality label selectors and pagination, POST, PUT with ``resourceVersion``
compare-and-swap, and DELETE with a UID precondition. Deleting an object
deletes its dependents once none of their owners exist, as Kubernetes'
garbage collector does. Faults can be injected per method and path, before
or after the request takes effect. :class:`Controller` binds new claims the
way agent-sandbox v1.0.13 does (DESIGN.md, 2.4): it adopts a Ready warm-pool
member, or creates a cold Sandbox when the pool has none.
"""

from __future__ import annotations

import asyncio
import copy
import datetime
import itertools
import json
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer

from trialpool.kubeapi import CLAIMS, PODS, SANDBOXES, WARM_POOLS, path

_PATH = re.compile(
    r"^(?P<collection>/(?:api/v1|apis/[^/]+/[^/]+)/namespaces/(?P<ns>[^/]+)/(?P<plural>[^/]+))"
    r"(?:/(?P<name>[^/]+))?$"
)

Hook = Callable[[str, dict[str, Any]], None]


def _now() -> str:
    return datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _status(code: int, reason: str, message: str) -> web.Response:
    body = {
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "reason": reason,
        "message": message,
        "code": code,
    }
    return web.json_response(body, status=code)


_REASONS = {
    400: "BadRequest",
    403: "Forbidden",
    404: "NotFound",
    408: "Timeout",
    409: "Conflict",
    422: "Invalid",
    429: "TooManyRequests",
    500: "InternalError",
    503: "ServiceUnavailable",
    504: "Timeout",
}


@dataclass
class Fault:
    """An injected failure for matching requests.

    ``status`` 0 closes the connection without an answer. With ``apply`` the
    request takes effect before the failure is returned.
    """

    method: str
    pattern: re.Pattern[str]
    status: int = 500
    apply: bool = False
    times: int = 1
    reason: str | None = None


@dataclass
class Hold:
    """Matching requests wait until ``release`` is set, then are served as usual.

    ``arrived`` is set when the first one is waiting.
    """

    method: str
    pattern: re.Pattern[str]
    times: int = 1
    release: asyncio.Event = field(default_factory=asyncio.Event)
    arrived: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class FakeApi:
    """The API server's state and its HTTP handler."""

    objects: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    requests: list[tuple[str, str]] = field(default_factory=list)
    faults: list[Fault] = field(default_factory=list)
    holds: list[Hold] = field(default_factory=list)
    on_create: list[Hook] = field(default_factory=list)
    page_size: int | None = None
    _versions: itertools.count[int] = field(default_factory=lambda: itertools.count(1))
    server: TestServer | None = None

    # --- direct access ---------------------------------------------------------

    def add(self, collection: str, obj: dict[str, Any]) -> dict[str, Any]:
        """Store an object as the API server would create it, bypassing faults."""
        stored = copy.deepcopy(obj)
        meta = stored.setdefault("metadata", {})
        meta.setdefault("uid", str(uuid.uuid4()))
        meta.setdefault("creationTimestamp", _now())
        meta["resourceVersion"] = str(next(self._versions))
        self.objects.setdefault(collection, {})[meta["name"]] = stored
        return stored

    def get(self, collection: str, name: str) -> dict[str, Any] | None:
        return self.objects.get(collection, {}).get(name)

    def items(self, collection: str) -> list[dict[str, Any]]:
        return list(self.objects.get(collection, {}).values())

    def update(self, collection: str, name: str, change: Callable[[dict[str, Any]], None]) -> None:
        """Change a stored object in place and bump its resourceVersion."""
        obj = self.objects[collection][name]
        change(obj)
        obj["metadata"]["resourceVersion"] = str(next(self._versions))

    def remove(self, collection: str, name: str) -> None:
        """Delete an object and collect its dependents."""
        self.objects.get(collection, {}).pop(name, None)
        self._collect()

    def fail(
        self,
        method: str,
        pattern: str,
        status: int = 500,
        *,
        apply: bool = False,
        times: int = 1,
        reason: str | None = None,
    ) -> None:
        self.faults.append(Fault(method, re.compile(pattern), status, apply, times, reason))

    def hold(self, method: str, pattern: str, *, times: int = 1) -> Hold:
        """Keep the next ``times`` matching requests waiting until the hold is released."""
        hold = Hold(method, re.compile(pattern), times)
        self.holds.append(hold)
        return hold

    def count(self, method: str, pattern: str) -> int:
        regex = re.compile(pattern)
        return sum(1 for m, p in self.requests if m == method and regex.search(p))

    # --- HTTP -------------------------------------------------------------------

    async def start(self) -> str:
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", self.handle)
        self.server = TestServer(app, host="127.0.0.1")
        await self.server.start_server()
        return f"http://127.0.0.1:{self.server.port}"

    async def close(self) -> None:
        if self.server is not None:
            await self.server.close()

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.requests.append((request.method, request.path))
        match = _PATH.match(request.path)
        if match is None:
            return _status(404, "NotFound", f"no route for {request.path}")
        body = await request.json() if request.can_read_body else None
        hold = self._hold(request.method, request.path)
        if hold is not None:
            hold.arrived.set()
            await hold.release.wait()
        fault = self._fault(request.method, request.path)
        if fault is not None and fault.apply:
            self._serve(request, match, body)
        if fault is not None:
            if fault.status == 0:
                assert request.transport is not None
                request.transport.close()
                return web.Response()
            reason = fault.reason or _REASONS.get(fault.status, "Unknown")
            return _status(fault.status, reason, "injected failure")
        return self._serve(request, match, body)

    def _hold(self, method: str, url_path: str) -> Hold | None:
        for hold in self.holds:
            if hold.times > 0 and hold.method == method and hold.pattern.search(url_path):
                hold.times -= 1
                return hold
        return None

    def _fault(self, method: str, url_path: str) -> Fault | None:
        for fault in self.faults:
            if fault.times > 0 and fault.method == method and fault.pattern.search(url_path):
                fault.times -= 1
                return fault
        return None

    def _serve(self, request: web.Request, match: re.Match[str], body: Any) -> web.Response:
        collection, name = match["collection"], match["name"]
        method = request.method
        if method == "GET" and name is None:
            return self._list(collection, request.query)
        if method == "GET":
            obj = self.get(collection, name)
            if obj is None:
                return _status(404, "NotFound", f"{name} not found")
            return web.json_response(obj)
        if method == "POST" and name is None:
            return self._create(collection, match["ns"], body)
        if method == "PUT" and name is not None:
            return self._replace(collection, name, body)
        if method == "DELETE" and name is not None:
            return self._delete(collection, name, body or {})
        return _status(405, "MethodNotAllowed", f"{method} {request.path}")

    def _list(self, collection: str, query: Any) -> web.Response:
        selector = _selector(query.get("labelSelector", ""))
        items = [
            obj
            for obj in sorted(self.items(collection), key=lambda o: o["metadata"]["name"])
            if selector(obj["metadata"].get("labels") or {})
        ]
        start = int(query.get("continue") or 0)
        limit = int(query.get("limit") or 0) or len(items) or 1
        if self.page_size is not None:
            limit = min(limit, self.page_size)
        page = items[start : start + limit]
        meta: dict[str, Any] = {"resourceVersion": str(next(self._versions))}
        if start + limit < len(items):
            meta["continue"] = str(start + limit)
        return web.json_response({"kind": "List", "metadata": meta, "items": page})

    def _create(self, collection: str, namespace: str, body: Any) -> web.Response:
        if not isinstance(body, dict) or not (body.get("metadata") or {}).get("name"):
            return _status(422, "Invalid", "metadata.name is required")
        name = body["metadata"]["name"]
        if self.get(collection, name) is not None:
            return _status(409, "AlreadyExists", f"{name} already exists")
        obj = copy.deepcopy(body)
        obj["metadata"].pop("uid", None)
        obj["metadata"].pop("resourceVersion", None)
        obj["metadata"]["namespace"] = namespace
        stored = self.add(collection, obj)
        for hook in list(self.on_create):
            hook(collection, stored)
        return web.json_response(self.get(collection, name), status=201)

    def _replace(self, collection: str, name: str, body: Any) -> web.Response:
        current = self.get(collection, name)
        if current is None:
            return _status(404, "NotFound", f"{name} not found")
        meta = (body or {}).get("metadata") or {}
        version = meta.get("resourceVersion")
        if version and version != current["metadata"]["resourceVersion"]:
            return _status(409, "Conflict", "the object has been modified")
        if meta.get("uid") and meta["uid"] != current["metadata"]["uid"]:
            return _status(409, "Conflict", "Precondition failed: UID")
        obj = copy.deepcopy(body)
        for key in ("uid", "creationTimestamp", "namespace", "deletionTimestamp"):
            if key in current["metadata"]:
                obj["metadata"][key] = current["metadata"][key]
        obj["metadata"]["resourceVersion"] = str(next(self._versions))
        self.objects[collection][name] = obj
        return web.json_response(obj)

    def _delete(self, collection: str, name: str, options: dict[str, Any]) -> web.Response:
        current = self.get(collection, name)
        if current is None:
            return _status(404, "NotFound", f"{name} not found")
        preconditions = options.get("preconditions") or {}
        uid = preconditions.get("uid")
        if uid and uid != current["metadata"]["uid"]:
            return _status(409, "Conflict", "Precondition failed: UID")
        version = preconditions.get("resourceVersion")
        if version and version != current["metadata"]["resourceVersion"]:
            return _status(409, "Conflict", "Precondition failed: ResourceVersion")
        self.remove(collection, name)
        return web.json_response({"kind": "Status", "status": "Success"})

    def _collect(self) -> None:
        """Delete dependents whose owners are all gone."""
        while True:
            live = {
                obj["metadata"]["uid"] for objs in self.objects.values() for obj in objs.values()
            }
            orphans = [
                (collection, name)
                for collection, objs in self.objects.items()
                for name, obj in objs.items()
                if (refs := obj["metadata"].get("ownerReferences"))
                and not any(ref.get("uid") in live for ref in refs)
            ]
            if not orphans:
                return
            for collection, name in orphans:
                self.objects[collection].pop(name, None)


def _selector(text: str) -> Callable[[dict[str, str]], bool]:
    """Equality-based label selectors: ``k=v``, ``k==v``, ``k!=v``, ``k`` and ``!k``."""
    terms: list[tuple[str, str, str]] = []  # (operator, key, value)
    for term in filter(None, (t.strip() for t in text.split(","))):
        if "!=" in term:
            key, value = term.split("!=", 1)
            terms.append(("!=", key, value))
        elif "=" in term:
            key, value = term.replace("==", "=").split("=", 1)
            terms.append(("=", key, value))
        elif term.startswith("!"):
            terms.append(("!", term[1:], ""))
        else:
            terms.append(("", term, ""))

    def matches(labels: dict[str, str]) -> bool:
        for operator, key, value in terms:
            if operator == "!=" and labels.get(key) == value:
                return False
            if operator == "=" and labels.get(key) != value:
                return False
            if operator == "!" and key in labels:
                return False
            if operator == "" and key not in labels:
                return False
        return True

    return matches


# --- agent-sandbox ----------------------------------------------------------------

POOL_LABEL = "agents.x-k8s.io/pool"


@dataclass
class Controller:
    """agent-sandbox v1.0.13's claim binding, reduced to what the lifecycle sees."""

    api: FakeApi
    namespace: str
    container: str = "task"
    #: Bind claims as they are created; off, tests bind with :meth:`bind`.
    auto_bind: bool = True
    adopted: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.api.on_create.append(self._created)

    def ns(self, resource: tuple[str, str]) -> str:
        return path(resource, self.namespace)

    def add_pool(self, name: str, size: int) -> dict[str, Any]:
        pool = self.api.add(
            self.ns(WARM_POOLS),
            {
                "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
                "kind": "SandboxWarmPool",
                "metadata": {"name": name, "namespace": self.namespace},
                "spec": {"replicas": size},
                "status": {"selector": f"{POOL_LABEL}={name}"},
            },
        )
        for index in range(size):
            self.add_member(pool, f"{name}-{index}")
        return pool

    def add_member(self, pool: dict[str, Any], name: str, *, ready: bool = True) -> None:
        owner = {
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxWarmPool",
            "name": pool["metadata"]["name"],
            "uid": pool["metadata"]["uid"],
            "controller": True,
        }
        labels = {POOL_LABEL: pool["metadata"]["name"]}
        sandbox = self.api.add(
            self.ns(SANDBOXES),
            {
                "apiVersion": "agents.x-k8s.io/v1beta1",
                "kind": "Sandbox",
                "metadata": {"name": name, "labels": labels, "ownerReferences": [owner]},
            },
        )
        self.add_pod(sandbox, labels=labels, ready=ready)

    def add_pod(
        self, sandbox: dict[str, Any], *, labels: dict[str, str] | None = None, ready: bool = True
    ) -> dict[str, Any]:
        owner = {
            "apiVersion": "agents.x-k8s.io/v1beta1",
            "kind": "Sandbox",
            "name": sandbox["metadata"]["name"],
            "uid": sandbox["metadata"]["uid"],
            "controller": True,
        }
        state = {"running": {"startedAt": _now()}} if ready else {"waiting": {}}
        return self.api.add(
            self.ns(PODS),
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": sandbox["metadata"]["name"],
                    "labels": dict(labels or {}),
                    "ownerReferences": [owner],
                },
                "spec": {"containers": [{"name": self.container}]},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                    "containerStatuses": [
                        {
                            "name": self.container,
                            "state": state,
                            "containerID": f"containerd://{uuid.uuid4().hex}" if ready else "",
                            "restartCount": 0,
                        }
                    ],
                },
            },
        )

    def _created(self, collection: str, obj: dict[str, Any]) -> None:
        if collection == self.ns(CLAIMS) and self.auto_bind:
            self.bind(obj["metadata"]["name"])

    def bind(self, claim_name: str) -> dict[str, Any]:
        """Bind a claim: adopt a Ready member of its pool, else create a cold one."""
        claim = self.api.get(self.ns(CLAIMS), claim_name)
        assert claim is not None
        pool_name = claim["spec"]["warmPoolRef"]["name"]
        claim_uid = claim["metadata"]["uid"]
        owner = {
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxClaim",
            "name": claim_name,
            "uid": claim_uid,
            "controller": True,
            "blockOwnerDeletion": True,
        }
        member = self._ready_member(pool_name)
        if member is not None:
            name = member["metadata"]["name"]

            def adopt(sandbox: dict[str, Any]) -> None:
                meta = sandbox["metadata"]
                meta["labels"].pop(POOL_LABEL, None)
                meta["labels"]["agents.x-k8s.io/launch-type"] = "warm"
                meta["labels"]["agents.x-k8s.io/claim-uid"] = claim_uid
                meta["ownerReferences"] = [owner]

            self.api.update(self.ns(SANDBOXES), name, adopt)
            self.adopted.append(name)
        else:
            name = f"{claim_name}-cold"
            sandbox = self.api.add(
                self.ns(SANDBOXES),
                {
                    "apiVersion": "agents.x-k8s.io/v1beta1",
                    "kind": "Sandbox",
                    "metadata": {
                        "name": name,
                        "labels": {
                            "agents.x-k8s.io/launch-type": "cold",
                            "agents.x-k8s.io/claim-uid": claim_uid,
                        },
                        "ownerReferences": [owner],
                    },
                },
            )
            self.add_pod(sandbox)

        def ready(obj: dict[str, Any]) -> None:
            obj["status"] = {
                "conditions": [{"type": "Ready", "status": "True"}],
                "sandbox": {"name": name},
            }

        self.api.update(self.ns(CLAIMS), claim_name, ready)
        bound = self.api.get(self.ns(SANDBOXES), name)
        assert bound is not None
        return bound

    def _ready_member(self, pool_name: str) -> dict[str, Any] | None:
        pool = self.api.get(self.ns(WARM_POOLS), pool_name)
        if pool is None:
            return None
        for sandbox in sorted(
            self.api.items(self.ns(SANDBOXES)), key=lambda s: s["metadata"]["name"]
        ):
            refs = sandbox["metadata"].get("ownerReferences") or []
            if [r.get("uid") for r in refs] != [pool["metadata"]["uid"]]:
                continue
            pod = self.api.get(self.ns(PODS), sandbox["metadata"]["name"])
            conditions = (pod or {}).get("status", {}).get("conditions") or []
            if any(c["type"] == "Ready" and c["status"] == "True" for c in conditions):
                return sandbox
        return None


def write_kubeconfig(directory: Path, server: str, *, namespace: str | None = None) -> str:
    """A token kubeconfig for the fake API server."""
    context: dict[str, str] = {"cluster": "fake", "user": "u"}
    if namespace is not None:
        context["namespace"] = namespace
    config = {
        "apiVersion": "v1",
        "kind": "Config",
        "current-context": "fake",
        "clusters": [{"name": "fake", "cluster": {"server": server}}],
        "contexts": [{"name": "fake", "context": context}],
        "users": [{"name": "u", "user": {"token": "fake-token"}}],
    }
    target = directory / "kubeconfig"
    target.write_text(json.dumps(config))  # JSON is YAML
    return str(target)
