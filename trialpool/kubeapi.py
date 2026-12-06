"""JSON requests to the Kubernetes API (DESIGN.md, section 12).

Claims, holder Leases and the binding chain are read and written with plain
REST calls over the cluster's :class:`~trialpool.kube.KubeAccess`, so every
write carries exactly the preconditions the lifecycle needs (a
``resourceVersion`` for compare-and-swap, a UID for deletes) and every
outcome is classified:

* :class:`ApiError`: the API server answered with a failure status. The
  request was processed and refused; it took no effect, except that a 5xx
  answer to a write is ambiguous (a proxy or the server may have failed
  after the write was stored).
* :class:`ApiUnavailable`: no answer. ``sent`` says whether the request may
  have reached the server; a write with ``sent=True`` may have taken effect.

A 401 is repeated once with freshly loaded credentials, as for the exec
upgrade (DESIGN.md, section 9); authentication fails before a request is
processed, so the repeat cannot apply a write twice.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import aiohttp

from trialpool.kube import CredentialError, Credentials, KubeAccess

#: Default bound on one request, including reading the response.
REQUEST_TIMEOUT_S = 30.0
#: The largest response body accepted.
MAX_RESPONSE_BYTES = 64 * 1024 * 1024
#: Page size for lists.
PAGE = 500

CLAIMS = ("extensions.agents.x-k8s.io/v1beta1", "sandboxclaims")
WARM_POOLS = ("extensions.agents.x-k8s.io/v1beta1", "sandboxwarmpools")
TEMPLATES = ("extensions.agents.x-k8s.io/v1beta1", "sandboxtemplates")
SANDBOXES = ("agents.x-k8s.io/v1beta1", "sandboxes")
LEASES = ("coordination.k8s.io/v1", "leases")
PODS = ("v1", "pods")
CONFIG_MAPS = ("v1", "configmaps")


def path(resource: tuple[str, str], namespace: str, name: str | None = None) -> str:
    """The namespaced collection path, or one object's path."""
    group_version, plural = resource
    base = "/api/v1" if group_version == "v1" else f"/apis/{group_version}"
    out = f"{base}/namespaces/{quote(namespace, safe='')}/{plural}"
    return out if name is None else f"{out}/{quote(name, safe='')}"


class ApiError(Exception):
    """The API server answered with a failure status."""

    def __init__(self, method: str, url_path: str, status: int, body: Mapping[str, Any]) -> None:
        self.method = method
        self.path = url_path
        self.status = status
        self.reason = str(body.get("reason") or "")
        self.message = str(body.get("message") or "")
        self.details: Mapping[str, Any] = body.get("details") or {}
        text = f"{method} {url_path}: HTTP {status}"
        if self.reason:
            text += f" {self.reason}"
        if self.message:
            text += f": {self.message}"
        super().__init__(text)

    @property
    def not_found(self) -> bool:
        return self.status == 404

    @property
    def conflict(self) -> bool:
        """A failed resourceVersion compare-and-swap or UID precondition."""
        return self.status == 409 and self.reason == "Conflict"

    @property
    def already_exists(self) -> bool:
        return self.status == 409 and self.reason == "AlreadyExists"

    @property
    def transient(self) -> bool:
        """Rate limiting, a request timeout or a server-side failure."""
        return self.status in (408, 429) or self.status >= 500


class ApiUnavailable(Exception):
    """The API server gave no answer.

    ``sent`` is false only when the request certainly did not reach the
    server: credentials could not be loaded, or no connection was made.
    ``permanent`` is true when repeating cannot help: the proxy refused the
    tunnel with a final status, or the server's certificate is not trusted.
    """

    def __init__(self, message: str, *, sent: bool, permanent: bool = False) -> None:
        super().__init__(message)
        self.sent = sent
        self.permanent = permanent


class KubeApi:
    """Bounded JSON requests for one kubeconfig context."""

    def __init__(self, access: KubeAccess, *, timeout_s: float = REQUEST_TIMEOUT_S) -> None:
        if not (timeout_s > 0 and math.isfinite(timeout_s)):
            raise ValueError("timeout_s must be positive and finite")
        self.access = access
        self.timeout_s = timeout_s
        self._root = str(access.server).rstrip("/")

    async def request(
        self,
        method: str,
        url_path: str,
        *,
        body: Mapping[str, Any] | None = None,
        params: Mapping[str, str] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        """Send one request and return the decoded JSON object it answered with."""
        access = self.access
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        url = self._root + url_path
        credentials: Credentials | None = None
        for attempt in (1, 2):
            try:
                # The second attempt follows a 401 and gets the replacement.
                credentials = await access.credentials(refused=credentials)
            except CredentialError as exc:
                raise ApiUnavailable(f"cannot load cluster credentials: {exc}", sent=False) from exc
            headers = {"Accept": "application/json"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            if credentials.authorization is not None:
                headers["Authorization"] = credentials.authorization
            try:
                async with asyncio.timeout(timeout_s or self.timeout_s):
                    async with access.http.request(
                        method,
                        url,
                        data=data,
                        params=params,
                        headers=headers,
                        ssl=credentials.ssl,
                        server_hostname=access.tls_server_name,
                        proxy=access.proxy,
                        allow_redirects=False,
                    ) as response:
                        status = response.status
                        raw = await _read_bounded(response)
            except aiohttp.ClientHttpProxyError as exc:
                raise ApiUnavailable(
                    f"{method} {url_path}: the proxy refused the tunnel with HTTP {exc.status}",
                    sent=False,
                    permanent=not (exc.status in (408, 429) or exc.status >= 500),
                ) from exc
            except aiohttp.ClientConnectorCertificateError as exc:
                raise ApiUnavailable(
                    f"{method} {url_path}: the API server's certificate is not trusted: {exc}",
                    sent=False,
                    permanent=True,
                ) from exc
            except aiohttp.ClientConnectorError as exc:
                raise ApiUnavailable(
                    f"{method} {url_path}: cannot reach the API server: {exc}", sent=False
                ) from exc
            except (aiohttp.ClientError, OSError) as exc:
                raise ApiUnavailable(f"{method} {url_path}: {exc!r}", sent=True) from exc
            except TimeoutError as exc:
                raise ApiUnavailable(f"{method} {url_path}: no answer in time", sent=True) from exc
            if len(raw) > MAX_RESPONSE_BYTES:
                raise ApiUnavailable(
                    f"{method} {url_path}: response larger than {MAX_RESPONSE_BYTES} bytes",
                    sent=True,
                )
            decoded = _decode(raw)
            if 200 <= status < 300:
                if decoded is None:
                    raise ApiUnavailable(
                        f"{method} {url_path}: HTTP {status} without a JSON object", sent=True
                    )
                return decoded
            if status == 401 and attempt == 1:
                continue
            raise ApiError(
                method, url_path, status, decoded or {"message": raw[:512].decode(errors="replace")}
            )
        raise AssertionError("unreachable")

    async def get(self, url_path: str) -> dict[str, Any]:
        return await self.request("GET", url_path)

    async def list_items(
        self, url_path: str, *, label_selector: str | None = None
    ) -> list[dict[str, Any]]:
        """Every item of a collection, read page by page from one snapshot."""
        items: list[dict[str, Any]] = []
        params = {"limit": str(PAGE)}
        if label_selector:
            params["labelSelector"] = label_selector
        while True:
            page = await self.request("GET", url_path, params=params)
            items.extend(page.get("items") or [])
            token = (page.get("metadata") or {}).get("continue")
            if not token:
                return items
            params = {**params, "continue": token}

    async def create(self, url_path: str, body: Mapping[str, Any]) -> dict[str, Any]:
        return await self.request("POST", url_path, body=body)

    async def replace(self, url_path: str, body: Mapping[str, Any]) -> dict[str, Any]:
        """PUT; with ``metadata.resourceVersion`` set this is a compare-and-swap."""
        return await self.request("PUT", url_path, body=body)

    async def delete(
        self,
        url_path: str,
        *,
        uid: str,
        resource_version: str | None = None,
        propagation: str = "Background",
    ) -> dict[str, Any]:
        """Delete the object only if it still has ``uid`` (and ``resource_version``)."""
        preconditions = {"uid": uid}
        if resource_version is not None:
            preconditions["resourceVersion"] = resource_version
        options = {
            "kind": "DeleteOptions",
            "apiVersion": "v1",
            "propagationPolicy": propagation,
            "preconditions": preconditions,
        }
        return await self.request("DELETE", url_path, body=options)


async def _read_bounded(response: aiohttp.ClientResponse) -> bytes:
    """The body, or its first ``MAX_RESPONSE_BYTES + 1`` bytes if it is longer."""
    body = bytearray()
    async for chunk in response.content.iter_chunked(64 * 1024):
        body += chunk
        if len(body) > MAX_RESPONSE_BYTES:
            break
    return bytes(body)


def _decode(raw: bytes) -> dict[str, Any] | None:
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None
