"""Kubernetes API access pinned to one kubeconfig context.

The context and cluster are resolved once and kept for the run (DESIGN.md,
10.2). Credentials are reloaded before each use, so exec plugins and rotated
token files keep working, and a request refused with HTTP 401 can be repeated
once with freshly loaded credentials (DESIGN.md, section 9).

Proxies follow kubeconfig's rules: the cluster's ``proxy-url``, otherwise
``HTTPS_PROXY`` or ``HTTP_PROXY`` for the server's scheme, minus the hosts
``NO_PROXY`` exempts, as Go's ``http.ProxyFromEnvironment`` resolves them.
Only ``http://`` proxies are supported: with an ``https://`` proxy, aiohttp
would apply the cluster's TLS settings to the proxy connection as well.
"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import ssl
from collections.abc import Mapping
from typing import Any

import aiohttp
import yarl
from kubernetes_asyncio import client, config
from kubernetes_asyncio.config import kube_config

from trialpool.errors import ConfigurationError


class CredentialError(Exception):
    """The kubeconfig's credentials could not be loaded."""


class RedirectRefused(aiohttp.ClientError):
    """The API server answered with a redirect, which is never followed."""

    def __init__(self, status: int, location: str) -> None:
        super().__init__(f"HTTP {status} redirect to {location!r} refused")
        self.status = status
        self.location = location


async def _refuse_redirect(
    session: aiohttp.ClientSession, context: Any, params: aiohttp.TraceRequestRedirectParams
) -> None:
    response = params.response
    raise RedirectRefused(response.status, response.headers.get("Location", ""))


def environment_proxy(server: yarl.URL, environ: Mapping[str, str] | None = None) -> str | None:
    """The proxy for ``server`` from the environment, as Go's ProxyFromEnvironment picks it."""
    env = os.environ if environ is None else environ

    def first(*names: str) -> str:
        for name in names:
            value = env.get(name, "")
            if value:
                return value
        return ""

    raw = (
        first("HTTPS_PROXY", "https_proxy")
        if server.scheme == "https"
        else first("HTTP_PROXY", "http_proxy")
    )
    if not raw or not _use_proxy(server, first("NO_PROXY", "no_proxy")):
        return None
    proxy = yarl.URL(raw)
    if not proxy.scheme or not proxy.host:
        proxy = yarl.URL("http://" + raw)
    return str(proxy)


def _use_proxy(server: yarl.URL, no_proxy: str) -> bool:
    """Go's ``httpproxy`` NO_PROXY rules: ``*``, IPs, CIDRs and domain suffixes."""
    host = (server.host or "").lower().strip("[]")
    port = str(server.port or (443 if server.scheme == "https" else 80))
    if host == "localhost":
        return False
    try:
        ip: ipaddress.IPv4Address | ipaddress.IPv6Address | None = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None and ip.is_loopback:
        return False
    for entry in (e.strip().lower() for e in no_proxy.split(",")):
        if not entry:
            continue
        if entry == "*":
            return False
        if "/" in entry:
            try:
                network = ipaddress.ip_network(entry, strict=False)
            except ValueError:
                continue
            if ip is not None and ip in network:
                return False
            continue
        entry_host, entry_port = _split_host_port(entry)
        try:
            entry_ip = ipaddress.ip_address(entry_host.strip("[]"))
        except ValueError:
            entry_ip = None
        if entry_ip is not None:
            if ip is not None and ip == entry_ip and entry_port in ("", port):
                return False
            continue
        if entry_host.startswith("*."):
            entry_host = entry_host[1:]
        match_host = not entry_host.startswith(".")
        suffix = entry_host if entry_host.startswith(".") else "." + entry_host
        if (host.endswith(suffix) or (match_host and host == suffix[1:])) and entry_port in (
            "",
            port,
        ):
            return False
    return True


def _split_host_port(entry: str) -> tuple[str, str]:
    if entry.startswith("["):
        end = entry.find("]")
        if end != -1:
            rest = entry[end + 1 :]
            return entry[: end + 1], rest[1:] if rest.startswith(":") else ""
    if entry.count(":") == 1:
        host, _, port = entry.partition(":")
        return host, port
    return entry, ""


class KubeAccess:
    """Credentials, TLS settings and an HTTP session for one kubeconfig context."""

    def __init__(
        self,
        loader: Any,
        configuration: Any,
        context: str,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self._loader = loader
        self._configuration = configuration
        self.context = context
        self.server = yarl.URL(configuration.host)
        if self.server.scheme not in ("https", "http") or not self.server.host:
            raise ConfigurationError(
                f"kubeconfig context {context!r} has an unusable server {configuration.host!r}"
            )
        configured: str | None = configuration.proxy
        proxy = configured or environment_proxy(self.server, environ)
        if proxy is not None:
            url = yarl.URL(proxy)
            source = "proxy-url" if configured else "the proxy environment"
            if url.scheme != "http" or not url.host:
                raise ConfigurationError(
                    f"kubeconfig context {context!r} gets proxy {proxy!r} from {source}; "
                    "only http:// proxies are supported"
                )
        self.proxy = proxy
        self._ssl: tuple[tuple[object, ...], ssl.SSLContext] | None = None
        # One reload at a time: concurrent sessions would otherwise run an
        # expired exec plugin once each.
        self._refresh_lock = asyncio.Lock()
        self._http: aiohttp.ClientSession | None = None
        user = getattr(loader, "_user", None)
        self._exec = user is not None and "exec" in user
        self._exec_cert: str | None = None
        if self._exec:
            self._guard_exec_plugin()

    @classmethod
    async def load(cls, context: str | None = None, config_file: str | None = None) -> KubeAccess:
        """Resolve a kubeconfig context; ``None`` selects the current context."""
        configuration = type.__call__(client.Configuration)
        try:
            loader = await config.load_kube_config(
                config_file=config_file,
                context=context,
                client_configuration=configuration,
                persist_config=False,
            )
        except config.ConfigException as exc:
            raise ConfigurationError(f"cannot load the kubeconfig: {exc}") from exc
        current = loader.current_context
        if not current:
            raise ConfigurationError("the kubeconfig selects no context")
        access = cls(loader, configuration, current["name"])
        if access._exec and not access._has_credential(None):
            raise ConfigurationError(
                "the kubeconfig's exec credential plugin returned neither a token "
                "nor a client certificate"
            )
        return access

    @property
    def tls_server_name(self) -> str | None:
        name: str | None = self._configuration.tls_server_name
        return name

    # --- credentials -------------------------------------------------------------

    def _has_credential(self, cert_before: str | None) -> bool:
        state = self._loader.__dict__
        cert = state.get("cert_file")
        return bool(state.get("token")) or (bool(cert) and cert != cert_before)

    def _guard_exec_plugin(self) -> None:
        """Make every exec-plugin run produce its own credential (DESIGN.md, 9).

        The loader keeps a credential it cached until it expires. When the
        plugin runs, the credential it replaces is dropped first, so output
        with neither a token nor a client certificate fails instead of
        leaving the superseded credential in use.
        """
        loader = self._loader
        original = loader.load_from_exec_plugin

        async def load_from_exec_plugin() -> bool:
            state = loader.__dict__
            expiry = state.get("exec_plugin_expiry")
            if expiry is not None and not kube_config._is_expired(expiry):
                return True
            state.pop("exec_plugin_expiry", None)
            state.pop("token", None)
            if self._exec_cert is not None and state.get("cert_file") == self._exec_cert:
                state.pop("cert_file", None)
                state.pop("key_file", None)
            cert_before = state.get("cert_file")
            result: bool = await original()
            if not self._has_credential(cert_before):
                raise CredentialError(
                    "the exec credential plugin returned neither a token nor a client "
                    "certificate and key"
                )
            if state.get("cert_file") != cert_before:
                self._exec_cert = state.get("cert_file")
            return result

        loader.load_from_exec_plugin = load_from_exec_plugin

    async def refresh(self, *, force: bool = False) -> None:
        """Reload credentials; ``force`` also discards a cached exec-plugin credential."""
        async with self._refresh_lock:
            if force:
                self._loader.__dict__.pop("exec_plugin_expiry", None)
            try:
                await self._loader.load_and_set(self._configuration)
            except BaseException:
                # Never send a credential a failed reload was meant to replace.
                self._configuration.api_key.pop("BearerToken", None)
                raise

    async def authorization(self) -> str | None:
        """The ``Authorization`` header value, if the context uses one."""
        settings = await self._configuration.auth_settings()
        entry = settings.get("BearerToken")
        value = entry["value"] if entry else None
        return value if isinstance(value, str) and value else None

    def ssl_context(self) -> ssl.SSLContext | bool:
        """TLS settings for the API server; ``False`` for a plain HTTP server."""
        if self.server.scheme == "http":
            return False
        c = self._configuration
        key = (c.ssl_ca_cert, c.cert_file, c.key_file, c.verify_ssl)
        if self._ssl is not None and self._ssl[0] == key:
            return self._ssl[1]
        context = ssl.create_default_context(cafile=c.ssl_ca_cert)
        if c.cert_file:
            context.load_cert_chain(c.cert_file, keyfile=c.key_file)
        if not c.verify_ssl:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        self._ssl = (key, context)
        return context

    # --- HTTP ---------------------------------------------------------------------

    @property
    def http(self) -> aiohttp.ClientSession:
        """The HTTP session for this cluster, created on first use.

        It ignores aiohttp's own proxy and netrc lookups (the proxy is
        resolved above) and refuses redirects, including on websocket
        upgrades, where aiohttp has no option to stop them.
        """
        if self._http is None or self._http.closed:
            trace = aiohttp.TraceConfig()
            trace.on_request_redirect.append(_refuse_redirect)
            # No session-wide time limit: an exec stream lives as long as its
            # operation, and callers bound each request themselves.
            self._http = aiohttp.ClientSession(
                trust_env=False,
                timeout=aiohttp.ClientTimeout(total=None),
                trace_configs=[trace],
            )
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.close()
            self._http = None
