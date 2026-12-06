"""Kubernetes API access pinned to one kubeconfig context.

The context and cluster are resolved once and kept for the run (DESIGN.md,
10.2). Credentials are reloaded before each use, so exec plugins and rotated
token files keep working, and a request refused with HTTP 401 can be repeated
once with freshly loaded credentials (DESIGN.md, section 9).
"""

from __future__ import annotations

import ssl
from typing import Any

import aiohttp
import yarl
from kubernetes_asyncio import client, config

from trialpool.errors import ConfigurationError

_PROXY_SCHEMES = ("http", "https")


class KubeAccess:
    """Credentials, TLS settings and an HTTP session for one kubeconfig context."""

    def __init__(self, loader: Any, configuration: Any, context: str) -> None:
        self._loader = loader
        self._configuration = configuration
        self.context = context
        self.server = yarl.URL(configuration.host)
        if self.server.scheme not in ("https", "http") or not self.server.host:
            raise ConfigurationError(
                f"kubeconfig context {context!r} has an unusable server {configuration.host!r}"
            )
        proxy = configuration.proxy
        if proxy is not None and yarl.URL(proxy).scheme not in _PROXY_SCHEMES:
            raise ConfigurationError(
                f"kubeconfig context {context!r} uses proxy-url {proxy!r}; "
                "only http and https proxies are supported"
            )
        self._ssl: tuple[tuple[object, ...], ssl.SSLContext] | None = None
        self._http: aiohttp.ClientSession | None = None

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
        return cls(loader, configuration, current["name"])

    @property
    def proxy(self) -> str | None:
        """The kubeconfig ``proxy-url``. Without one, the environment's proxy applies."""
        proxy: str | None = self._configuration.proxy
        return proxy

    @property
    def tls_server_name(self) -> str | None:
        name: str | None = self._configuration.tls_server_name
        return name

    async def refresh(self, *, force: bool = False) -> None:
        """Reload credentials; ``force`` also discards a cached exec-plugin credential."""
        if force:
            self._loader.__dict__.pop("exec_plugin_expiry", None)
        await self._loader.load_and_set(self._configuration)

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

    @property
    def http(self) -> aiohttp.ClientSession:
        """The HTTP session for this cluster, created on first use."""
        if self._http is None or self._http.closed:
            # No session-wide time limit: an exec stream lives as long as its
            # operation, and callers bound each request themselves.
            self._http = aiohttp.ClientSession(
                trust_env=True, timeout=aiohttp.ClientTimeout(total=None)
            )
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.close()
            self._http = None
