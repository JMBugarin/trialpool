"""Kubernetes API access pinned to one kubeconfig context.

The context and cluster are resolved once and kept for the run (DESIGN.md,
10.2). Every request authenticates with one :class:`Credentials` snapshot:
the ``Authorization`` value and the TLS settings, client certificate
included, published together (DESIGN.md, section 9). Static credentials are
reloaded for each snapshot, so rotated token files keep working. An exec
plugin's credential is kept until its expiry passes or the API server
refuses it, and Trialpool runs the plugin itself, without a terminal. A
request refused with HTTP 401 can be repeated once with the snapshot that
replaces the refused one.

Proxies follow kubeconfig's rules: the cluster's ``proxy-url``, otherwise
``HTTPS_PROXY`` or ``HTTP_PROXY`` for the server's scheme, minus the hosts
``NO_PROXY`` exempts, as Go's ``http.ProxyFromEnvironment`` resolves them
(``tests/vectors/proxy_env.json`` holds the cases both are checked against).
Only ``http://`` proxies to ``https://`` API servers are supported: with an
``https://`` proxy, aiohttp would apply the cluster's TLS settings to the
proxy connection as well, and a plain HTTP API server behind a proxy could
not be told apart from the proxy.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import datetime
import ipaddress
import json
import os
import re
import signal
import ssl
import tempfile
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import aiohttp
import yarl
from kubernetes_asyncio import client
from kubernetes_asyncio.config import kube_config

from trialpool.errors import ConfigurationError

#: The longest an exec credential plugin may run.
EXEC_TIMEOUT_S = 120.0
#: The most output read from an exec credential plugin.
EXEC_OUTPUT_BYTES = 1024 * 1024
#: How much of a failing plugin's stderr its error message keeps.
EXEC_STDERR_BYTES = 4096
#: How long to wait for a stopped plugin's process to be reaped.
_REAP_S = 5.0

_EXEC_API_VERSIONS = ("client.authentication.k8s.io/v1", "client.authentication.k8s.io/v1beta1")
_EXEC_CLUSTER_EXTENSION = "client.authentication.k8s.io/exec"
#: Credentials a user entry may hold besides ``exec``.
_OTHER_CREDENTIALS = (
    "token",
    "tokenFile",
    "client-certificate",
    "client-certificate-data",
    "client-key",
    "client-key-data",
    "username",
    "password",
    "auth-provider",
)
_IMPERSONATION = ("as", "as-uid", "as-groups", "as-user-extra")

#: A token as the exec plugin returns it: visible ASCII only.
_TOKEN = re.compile(r"[\x21-\x7e]+")
#: The ``Authorization`` value of a static credential.
_AUTHORIZATION = re.compile(r"(?:Bearer|Basic) [\x21-\x7e]+")
#: RFC 3339 as Go's ``time.RFC3339`` parses it.
_RFC3339 = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})")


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


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


# --- proxies --------------------------------------------------------------------

_IP = ipaddress.IPv4Address | ipaddress.IPv6Address


def environment_proxy(
    server: str | yarl.URL, environ: Mapping[str, str] | None = None
) -> str | None:
    """The proxy for ``server`` from the environment, as Go's ProxyFromEnvironment picks it.

    Go refuses ``HTTP_PROXY`` for ``http://`` targets when ``REQUEST_METHOD``
    is set (a CGI environment, where the variable may come from a request
    header); that refusal is a :class:`ConfigurationError` here. A proxy
    value that cannot be parsed is one as well, where Go would connect
    directly.
    """
    env = os.environ if environ is None else environ

    def first(*names: str) -> str:
        for name in names:
            value = env.get(name, "")
            if value:
                return value
        return ""

    scheme, host, port = _canonical_address(str(server))
    if scheme == "https":
        raw = first("HTTPS_PROXY", "https_proxy")
    elif scheme == "http":
        raw = first("HTTP_PROXY", "http_proxy")
        if raw and env.get("REQUEST_METHOD", ""):
            raise ConfigurationError(
                "refusing to use HTTP_PROXY in a CGI environment (REQUEST_METHOD is set), "
                "as Go does"
            )
    else:
        return None
    if not raw:
        return None
    proxy = _parse_proxy(raw)
    if not _use_proxy(host, port, first("NO_PROXY", "no_proxy")):
        return None
    return proxy


def _parse_proxy(raw: str) -> str:
    """Go's ``parseProxy``: a value without a scheme and host gets ``http://``."""
    try:
        url = yarl.URL(raw)
        if not url.scheme or not url.host:
            url = yarl.URL("http://" + raw)
        if not url.host:
            raise ValueError("no host")
    except ValueError:
        raise ConfigurationError(
            "a proxy variable in the environment cannot be parsed as a URL"
        ) from None
    return str(url)


_OPTIONAL_PORT = re.compile(r"(?::[0-9]*)?")


def _canonical_address(server: str) -> tuple[str, str, str]:
    """Go's ``canonicalAddr``: scheme, host as written (ASCII form) and port."""
    parts = urllib.parse.urlsplit(server)
    host, port = parts.netloc.rpartition("@")[2], ""
    colon = host.rfind(":")
    if colon != -1 and _OPTIONAL_PORT.fullmatch(host[colon:]):
        host, port = host[:colon], host[colon + 1 :]
    host = urllib.parse.unquote(host)  # Go's url.Parse unescapes the host
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    scheme = parts.scheme.lower()
    return scheme, _idna_ascii(host), port or {"https": "443", "http": "80"}.get(scheme, "")


def _idna_ascii(name: str) -> str:
    """Go's ``idnaASCII``: ASCII stays as it is, other names get IDNA form."""
    if name.isascii():
        return name
    try:
        return yarl.URL.build(scheme="http", host=name).raw_host or name
    except (ValueError, UnicodeError):
        return name


def _split_host_port(hostport: str) -> tuple[str, str] | None:
    """Go's ``net.SplitHostPort``; ``None`` where it fails."""
    i = hostport.rfind(":")
    if i < 0:
        return None
    j = k = 0
    if hostport.startswith("["):
        end = hostport.find("]")
        if end < 0 or end + 1 != i:
            return None
        host = hostport[1:end]
        j, k = 1, end + 1
    else:
        host = hostport[:i]
        if ":" in host:
            return None
    if "[" in hostport[j:] or "]" in hostport[k:]:
        return None
    return host, hostport[i + 1 :]


def _parse_ip(text: str, *, zone: bool = False) -> _IP | None:
    """Go's ``net.ParseIP`` (no zone) or ``netip.ParseAddr`` (``zone``).

    The zone is dropped and an IPv4-mapped IPv6 address is taken as IPv4,
    as Go's ``IP.Equal`` and ``IPNet.Contains`` compare them.
    """
    if "%" in text and not zone:
        return None
    try:
        ip = ipaddress.ip_address(text)
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip.ipv4_mapped
        if ip.scope_id is not None:
            return ipaddress.IPv6Address(ip.packed)
    return ip


def _parse_cidr(text: str) -> ipaddress.IPv4Network | ipaddress.IPv6Network | None:
    """Go's ``net.ParseCIDR``: an address, a slash and a decimal prefix length."""
    address, slash, prefix = text.partition("/")
    if not slash or not prefix.isascii() or not prefix.isdigit() or "%" in address:
        return None
    try:
        return ipaddress.ip_network(f"{ipaddress.ip_address(address)}/{int(prefix)}", strict=False)
    except ValueError:
        return None


def _use_proxy(host: str, port: str, no_proxy: str) -> bool:
    """Go's ``httpproxy`` ``useProxy`` with its NO_PROXY matchers."""
    if host == "localhost":
        return False
    ip = _parse_ip(host, zone=True)
    if ip is not None and ip.is_loopback:
        return False
    host = host.strip().lower()
    for entry in no_proxy.split(","):
        entry = entry.strip().lower()
        if not entry:
            continue
        if entry == "*":
            return False
        network = _parse_cidr(entry)
        if network is not None:
            if ip is not None and ip.version == network.version and ip in network:
                return False
            continue
        split = _split_host_port(entry)
        entry_port = ""
        if split is not None:
            entry_host, entry_port = split
            if not entry_host:
                continue
            if entry_host.startswith("[") and entry_host.endswith("]"):
                entry_host = entry_host[1:-1]
        else:
            entry_host = entry
        entry_ip = _parse_ip(entry_host)
        if entry_ip is not None:
            if ip is not None and ip == entry_ip and entry_port in ("", port):
                return False
            continue
        if not entry_host:
            continue
        if entry_host.startswith("*."):
            entry_host = entry_host[1:]
        match_host = not entry_host.startswith(".")
        if match_host:
            entry_host = "." + entry_host
        suffix = "." + _idna_ascii(entry_host[1:])
        if ip is not None:
            continue  # domain entries never match an address
        if (host.endswith(suffix) or (match_host and host == suffix[1:])) and entry_port in (
            "",
            port,
        ):
            return False
    return True


def _describe_proxy(url: str) -> str:
    """A proxy URL without credentials, path or query, for messages."""
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    with contextlib.suppress(ValueError):
        if parts.port is not None:
            host += f":{parts.port}"
    return f"{parts.scheme}://{host}" if parts.scheme else host or "(no host)"


# --- exec credential plugins ------------------------------------------------------


@dataclasses.dataclass(frozen=True, eq=False)
class Credentials:
    """Everything one request authenticates with, published together."""

    #: Increases with every published snapshot.
    generation: int
    #: The ``Authorization`` header value, if any.
    authorization: str | None
    #: TLS settings, client certificate included; ``False`` for plain HTTP.
    ssl: ssl.SSLContext | bool
    #: When an exec credential stops being reused.
    expiry: datetime.datetime | None = None

    def expired(self, now: datetime.datetime) -> bool:
        return self.expiry is not None and now >= self.expiry


@dataclasses.dataclass(frozen=True)
class ExecPlugin:
    """A kubeconfig ``exec`` credential plugin (DESIGN.md, section 9).

    It runs as client-go runs it, except that it never gets a terminal:
    standard input is empty, ``spec.interactive`` is false, it runs in a
    session of its own, and it is stopped after :data:`EXEC_TIMEOUT_S`.
    """

    api_version: str
    command: str
    args: tuple[str, ...]
    env: tuple[tuple[str, str], ...]
    install_hint: str
    #: ``spec.cluster`` when the plugin asks for cluster information.
    cluster: Mapping[str, Any] | None

    @classmethod
    def from_kubeconfig(
        cls, spec: Any, *, base_dir: str, cluster: Mapping[str, Any] | None
    ) -> ExecPlugin:
        def bad(what: str) -> ConfigurationError:
            return ConfigurationError(f"the kubeconfig's exec plugin {what}")

        if not isinstance(spec, dict):
            raise bad("entry is not a mapping")
        api_version = spec.get("apiVersion")
        if api_version not in _EXEC_API_VERSIONS:
            raise bad(f"has apiVersion {api_version!r}; supported: {', '.join(_EXEC_API_VERSIONS)}")
        command = spec.get("command")
        if not isinstance(command, str) or not command:
            raise bad("has no command")
        if os.sep in command and not os.path.isabs(command):
            # As client-go: a relative path is relative to the kubeconfig file.
            command = os.path.join(base_dir, command)
        args = spec.get("args") or []
        if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
            raise bad("args must be a list of strings")
        env = spec.get("env") or []
        if not isinstance(env, list) or not all(
            isinstance(e, dict)
            and isinstance(e.get("name"), str)
            and isinstance(e.get("value"), str)
            for e in env
        ):
            raise bad("env must be a list of name and value strings")
        mode = spec.get("interactiveMode")
        if mode == "Always":
            raise bad(
                "needs a terminal (interactiveMode Always); Trialpool runs plugins without one"
            )
        if mode not in (None, "Never", "IfAvailable"):
            raise bad(f"has an unknown interactiveMode {mode!r}")
        hint = spec.get("installHint") or ""
        if not isinstance(hint, str):
            raise bad("installHint must be a string")
        provide = spec.get("provideClusterInfo", False)
        if not isinstance(provide, bool):
            raise bad("provideClusterInfo must be true or false")
        return cls(
            api_version=api_version,
            command=command,
            args=tuple(args),
            env=tuple((e["name"], e["value"]) for e in env),
            install_hint=hint,
            cluster=cluster if provide else None,
        )

    async def run(self) -> Mapping[str, Any]:
        """Run the plugin once and return the ``status`` of its ExecCredential."""
        spec: dict[str, Any] = {"interactive": False}
        if self.cluster is not None:
            spec["cluster"] = dict(self.cluster)
        info = {"apiVersion": self.api_version, "kind": "ExecCredential", "spec": spec}
        env = {**os.environ, **dict(self.env), "KUBERNETES_EXEC_INFO": json.dumps(info)}
        try:
            proc = await asyncio.create_subprocess_exec(
                self.command,
                *self.args,
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except OSError as exc:
            message = (
                f"cannot run the exec credential plugin {self.command!r}: {exc.strerror or exc}"
            )
            if self.install_hint:
                message += f" ({self.install_hint.strip()})"
            raise CredentialError(message) from None
        if proc.stdout is None or proc.stderr is None:
            raise AssertionError("the plugin's output pipes are missing")
        out = asyncio.ensure_future(_read_head(proc.stdout, EXEC_OUTPUT_BYTES))
        err = asyncio.ensure_future(_read_tail(proc.stderr, EXEC_STDERR_BYTES))
        try:
            async with asyncio.timeout(EXEC_TIMEOUT_S):
                stdout = await out
                if len(stdout) > EXEC_OUTPUT_BYTES:
                    raise CredentialError(
                        f"the exec credential plugin wrote more than {EXEC_OUTPUT_BYTES} bytes"
                    )
                stderr = await err
                code = await proc.wait()
        except TimeoutError:
            raise CredentialError(
                f"the exec credential plugin did not finish within {EXEC_TIMEOUT_S:g} s"
            ) from None
        finally:
            out.cancel()
            err.cancel()
            if proc.returncode is None:
                # The plugin's whole session: helpers it started end with it.
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.killpg(proc.pid, signal.SIGKILL)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(proc.wait(), _REAP_S)
        if code != 0:
            what = f"exited with status {code}" if code > 0 else f"was ended by signal {-code}"
            detail = stderr.decode(errors="replace").strip()
            raise CredentialError(
                f"the exec credential plugin {what}" + (f": {detail}" if detail else "")
            )
        try:
            response = json.loads(stdout)
        except ValueError:
            raise CredentialError("the exec credential plugin's output is not JSON") from None
        if not isinstance(response, dict):
            raise CredentialError("the exec credential plugin's output is not a JSON object")
        if response.get("apiVersion") != self.api_version:
            raise CredentialError(
                f"the exec credential plugin answered with apiVersion "
                f"{response.get('apiVersion')!r}, not {self.api_version!r}"
            )
        if response.get("kind") != "ExecCredential":
            raise CredentialError(
                f"the exec credential plugin answered with kind {response.get('kind')!r}"
            )
        status = response.get("status")
        if not isinstance(status, dict):
            raise CredentialError("the exec credential plugin's answer has no status object")
        return status


async def _read_head(stream: asyncio.StreamReader, limit: int) -> bytes:
    """Read to the end, or stop once more than ``limit`` bytes arrived."""
    data = bytearray()
    while chunk := await stream.read(64 * 1024):
        data += chunk
        if len(data) > limit:
            break
    return bytes(data)


async def _read_tail(stream: asyncio.StreamReader, limit: int) -> bytes:
    """Read to the end and keep the last ``limit`` bytes."""
    data = bytearray()
    while chunk := await stream.read(64 * 1024):
        data += chunk
        del data[:-limit]
    return bytes(data)


def _exec_output(
    status: Mapping[str, Any],
) -> tuple[str | None, tuple[str, str] | None, datetime.datetime | None]:
    """Validate an ExecCredential status as client-go does (DESIGN.md, section 9)."""

    def text(name: str) -> str:
        value = status.get(name)
        if value is None:
            return ""
        if not isinstance(value, str):
            raise CredentialError(f"the exec credential plugin's {name} is not a string")
        return value

    token, cert, key = text("token"), text("clientCertificateData"), text("clientKeyData")
    if not token and not cert and not key:
        raise CredentialError(
            "the exec credential plugin returned neither a token nor a client certificate and key"
        )
    if bool(cert) != bool(key):
        raise CredentialError(
            "the exec credential plugin returned a client certificate or key without the other"
        )
    if token and not _TOKEN.fullmatch(token):
        raise CredentialError(
            "the exec credential plugin returned a token with characters a header cannot carry"
        )
    return token or None, (cert, key) if cert else None, _expiry(status.get("expirationTimestamp"))


def _expiry(value: Any) -> datetime.datetime | None:
    if value is None:
        return None
    match = _RFC3339.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise CredentialError(
            f"the exec credential plugin's expirationTimestamp {value!r} is not an RFC 3339 time"
        )
    seconds, fraction, zone = match.groups()
    try:
        moment = datetime.datetime.fromisoformat(
            f"{seconds}.{(fraction or '0')[:6].ljust(6, '0')}{'+00:00' if zone == 'Z' else zone}"
        )
    except ValueError:
        raise CredentialError(
            f"the exec credential plugin's expirationTimestamp {value!r} is not a valid time"
        ) from None
    return moment.astimezone(datetime.UTC)


def _no_password() -> str:
    raise CredentialError("the client key is encrypted, and no password can be given")


def _load_client_pem(context: ssl.SSLContext, cert: str, key: str) -> None:
    """Load a PEM certificate and key; the files exist only while they load."""
    with tempfile.TemporaryDirectory(prefix="trialpool-") as directory:
        paths = []
        for name, data in (("cert.pem", cert), ("key.pem", key)):
            path = os.path.join(directory, name)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(data)
            paths.append(path)
        try:
            context.load_cert_chain(paths[0], paths[1], password=_no_password)
        except (ssl.SSLError, OSError, ValueError) as exc:
            raise CredentialError(
                f"the exec credential plugin's client certificate and key cannot be used: {exc}"
            ) from None


def _cluster_info(cluster: Any, base_dir: str) -> dict[str, Any]:
    """``spec.cluster`` for a plugin with ``provideClusterInfo`` (client-go's fields)."""
    info: dict[str, Any] = {"server": cluster.get("server", "")}
    if cluster.get("tls-server-name"):
        info["tls-server-name"] = cluster["tls-server-name"]
    if cluster.get("insecure-skip-tls-verify"):
        info["insecure-skip-tls-verify"] = True
    ca: bytes | None = None
    if cluster.get("certificate-authority-data"):
        try:
            ca = base64.b64decode(cluster["certificate-authority-data"], validate=True)
        except (ValueError, TypeError):
            raise ConfigurationError(
                "the kubeconfig's certificate-authority-data is not base64"
            ) from None
    elif cluster.get("certificate-authority"):
        try:
            ca = Path(base_dir, cluster["certificate-authority"]).read_bytes()
        except OSError as exc:
            raise ConfigurationError(
                f"cannot read the kubeconfig's certificate-authority: {exc}"
            ) from None
    if ca:
        info["certificate-authority-data"] = base64.b64encode(ca).decode()
    if cluster.get("proxy-url"):
        info["proxy-url"] = cluster["proxy-url"]
    if cluster.get("disable-compression"):
        info["disable-compression"] = True
    for extension in cluster.get("extensions") or ():
        if isinstance(extension, dict) and extension.get("name") == _EXEC_CLUSTER_EXTENSION:
            info["config"] = extension.get("extension")
    return info


async def _handled_by_trialpool() -> bool:
    return True


# --- access -----------------------------------------------------------------------


class KubeAccess:
    """Credentials, TLS settings and an HTTP session for one kubeconfig context."""

    def __init__(
        self,
        loader: Any,
        configuration: Any,
        context: str,
        *,
        plugin: ExecPlugin | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self._loader = loader
        self._configuration = configuration
        self.context = context
        self.server = yarl.URL(configuration.host)
        if self.server.scheme not in ("https", "http") or not self.server.host:
            raise ConfigurationError(f"kubeconfig context {context!r} has an unusable server")
        configured: str | None = configuration.proxy
        if configured:
            source = "proxy-url"
            try:
                url = yarl.URL(configured)
            except ValueError:
                raise ConfigurationError(
                    f"kubeconfig context {context!r} has a proxy-url that is not a URL"
                ) from None
            proxy: str | None = configured
        else:
            source = "the proxy environment"
            proxy = environment_proxy(configuration.host, environ)
            url = yarl.URL(proxy) if proxy is not None else yarl.URL()
        if proxy is not None:
            if url.scheme != "http" or not url.host:
                raise ConfigurationError(
                    f"kubeconfig context {context!r} gets proxy {_describe_proxy(proxy)} from "
                    f"{source}; only http:// proxies are supported"
                )
            if self.server.scheme == "http":
                raise ConfigurationError(
                    f"kubeconfig context {context!r} would reach its http:// API server through "
                    f"proxy {_describe_proxy(proxy)} from {source}; a plain HTTP server is only "
                    "supported without a proxy (exempt it with NO_PROXY or use https://)"
                )
        self.proxy = proxy
        self._plugin = plugin
        self._current: Credentials | None = None
        self._generation = 0
        self._running: asyncio.Task[Credentials] | None = None
        # Static reloads run one at a time.
        self._reload_lock = asyncio.Lock()
        self._tls: tuple[tuple[object, ...], ssl.SSLContext] | None = None
        self._http: aiohttp.ClientSession | None = None

    @classmethod
    async def load(cls, context: str | None = None, config_file: str | None = None) -> KubeAccess:
        """Resolve a kubeconfig context; ``None`` selects the current context.

        ``config_file`` defaults to ``KUBECONFIG`` (a list of files), then
        ``~/.kube/config``. The credentials are loaded once here, so a broken
        plugin or token file is a :class:`ConfigurationError`.
        """
        paths = config_file or os.environ.get("KUBECONFIG") or str(Path.home() / ".kube/config")
        try:
            merger = kube_config.KubeConfigMerger(paths)
            if merger.config is None:
                raise ConfigurationError(f"no kubeconfig file found at {paths!r}")
            loader = kube_config.KubeConfigLoader(
                config_dict=merger.config, config_base_path=None, active_context=context
            )
            current = loader.current_context
            if not current:
                raise ConfigurationError("the kubeconfig selects no context")
            plugin = _plugin_for(merger.config, current)
            if plugin is not None:
                # Trialpool runs the plugin itself (DESIGN.md, section 9).
                loader.load_from_exec_plugin = _handled_by_trialpool  # type: ignore[method-assign]
            configuration = type.__call__(client.Configuration)
            await loader.load_and_set(configuration)
        except ConfigurationError:
            raise
        except Exception as exc:
            raise ConfigurationError(f"cannot load the kubeconfig: {exc}") from exc
        access = cls(loader, configuration, current["name"], plugin=plugin)
        try:
            await access.credentials()
        except CredentialError as exc:
            await access.aclose()
            raise ConfigurationError(
                f"cannot load the credentials of kubeconfig context {current['name']!r}: {exc}"
            ) from exc
        return access

    @property
    def namespace(self) -> str:
        """The context's namespace, as kubectl selects it: ``default`` when unset."""
        current = self._loader.current_context
        context = current.get("context") if isinstance(current, dict) else None
        value = context.get("namespace") if isinstance(context, dict) else None
        return value if isinstance(value, str) and value else "default"

    @property
    def tls_server_name(self) -> str | None:
        name: str | None = self._configuration.tls_server_name
        return name

    # --- credentials -------------------------------------------------------------

    async def credentials(self, *, refused: Credentials | None = None) -> Credentials:
        """The credentials to send now (DESIGN.md, section 9).

        ``refused`` is a snapshot the API server answered with HTTP 401. An
        exec credential is then replaced, unless a newer snapshot already
        replaced it; concurrent callers share one plugin run, and a run
        outlives a caller that stops waiting. A credential the run replaces
        is never handed out again, even if the run fails.

        Raises :class:`CredentialError`.
        """
        if self._plugin is None:
            async with self._reload_lock:
                return await self._reload()
        task = self._running
        if task is None:
            current = self._current
            if (
                current is not None
                and not current.expired(_utcnow())
                and (refused is None or refused.generation < current.generation)
            ):
                return current
            self._current = None
            task = self._running = asyncio.create_task(self._run_plugin())
            task.add_done_callback(_retrieve)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            this = asyncio.current_task()
            if task.cancelled() and this is not None and not this.cancelling():
                # The run was stopped by aclose(), not this caller.
                raise CredentialError("the cluster access was closed") from None
            raise

    async def _run_plugin(self) -> Credentials:
        plugin = self._plugin
        if plugin is None:
            raise AssertionError("no exec plugin")
        try:
            status = await plugin.run()
            token, pair, expiry = _exec_output(status)
            if self.server.scheme == "http":
                if pair is not None:
                    raise CredentialError(
                        "the exec credential plugin returned a client certificate, "
                        "which a plain http:// API server cannot receive"
                    )
                tls: ssl.SSLContext | bool = False
            elif pair is None:
                tls = self._static_tls()
            else:
                tls = self._new_tls()
                _load_client_pem(tls, *pair)
        except (CredentialError, asyncio.CancelledError):
            self._running = None
            raise
        except Exception as exc:
            self._running = None
            raise CredentialError(f"the cluster's TLS settings cannot be loaded: {exc}") from exc
        try:
            self._generation += 1
            self._current = Credentials(
                self._generation, f"Bearer {token}" if token else None, tls, expiry
            )
            return self._current
        finally:
            self._running = None

    async def _reload(self) -> Credentials:
        """Static credentials, read again (tokens files and auth providers rotate)."""
        try:
            await self._loader.load_and_set(self._configuration)
            settings = await self._configuration.auth_settings()
            entry = settings.get("BearerToken")
            value = entry["value"] if entry else None
            authorization = value.strip() if isinstance(value, str) and value.strip() else None
            if authorization is not None and not _AUTHORIZATION.fullmatch(authorization):
                raise CredentialError("the kubeconfig's token cannot be sent in a header")
            tls = self._static_tls() if self.server.scheme == "https" else False
        except CredentialError:
            raise
        except Exception as exc:
            raise CredentialError(str(exc) or type(exc).__name__) from exc
        current = self._current
        if current is not None and current.authorization == authorization and current.ssl is tls:
            return current
        self._generation += 1
        self._current = Credentials(self._generation, authorization, tls)
        return self._current

    def _new_tls(self) -> ssl.SSLContext:
        c = self._configuration
        context = ssl.create_default_context(cafile=c.ssl_ca_cert)
        if not c.verify_ssl:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        return context

    def _static_tls(self) -> ssl.SSLContext:
        """The cluster's TLS settings with the kubeconfig's own client certificate."""
        c = self._configuration
        key = (c.ssl_ca_cert, c.cert_file, c.key_file, c.verify_ssl)
        if self._tls is not None and self._tls[0] == key:
            return self._tls[1]
        context = self._new_tls()
        if c.cert_file:
            context.load_cert_chain(c.cert_file, keyfile=c.key_file, password=_no_password)
        self._tls = (key, context)
        return context

    # --- HTTP ---------------------------------------------------------------------

    @property
    def http(self) -> aiohttp.ClientSession:
        """The HTTP session for this cluster, created on first use.

        It ignores aiohttp's own proxy and netrc lookups (the proxy is
        resolved above) and refuses redirects, including on websocket
        upgrades, where aiohttp has no option to stop them. It never sends a
        request again by itself: aiohttp repeats GET, PUT and DELETE once
        when the connection ends before an answer, which would start a
        second launcher or turn a stored write into a conflict. Connections
        are pooled per TLS context, so a rotated client certificate never
        rides on a connection made with the one it replaced.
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
            # The switch aiohttp's own test client uses (3.14); the unit
            # tests check that an unanswered request goes out once.
            self._http._retry_connection = False
        return self._http

    async def aclose(self) -> None:
        task, self._running = self._running, None
        if task is not None:
            task.cancel()
            await asyncio.wait({task})
        if self._http is not None:
            await self._http.close()
            self._http = None


def _retrieve(task: asyncio.Task[Credentials]) -> None:
    """Consume a plugin run's failure that no caller waited for."""
    if not task.cancelled():
        task.exception()


def _plugin_for(config: Any, current: Mapping[str, Any]) -> ExecPlugin | None:
    """The context user's exec plugin, refusing credentials it would compete with."""
    context = current.get("context") or {}
    user_name = context.get("user")
    entry = config["users"].get_with_name(user_name, safe=True) if user_name else None
    user = entry["user"] if entry is not None and entry.safe_get("user") else None
    fields = user.value if user is not None else {}
    impersonation = [name for name in _IMPERSONATION if fields.get(name)]
    if impersonation:
        raise ConfigurationError(
            f"the kubeconfig user {user_name!r} sets {', '.join(impersonation)}; "
            "impersonation is not supported"
        )
    if user is None or "exec" not in fields:
        return None
    others = [name for name in _OTHER_CREDENTIALS if fields.get(name)]
    if others:
        raise ConfigurationError(
            f"the kubeconfig user {user_name!r} sets an exec plugin and {', '.join(others)}; "
            "kubectl would use the latter and the Python client the plugin, so keep only one"
        )
    base_dir = os.path.dirname(os.path.abspath(user.path)) if user.path else os.getcwd()
    cluster_entry = config["clusters"].get_with_name(context.get("cluster"))
    cluster_node = cluster_entry["cluster"]
    cluster_dir = (
        os.path.dirname(os.path.abspath(cluster_node.path)) if cluster_node.path else os.getcwd()
    )
    spec = fields["exec"]
    provide = isinstance(spec, dict) and spec.get("provideClusterInfo") is True
    return ExecPlugin.from_kubeconfig(
        spec,
        base_dir=base_dir,
        cluster=_cluster_info(cluster_node.value, cluster_dir) if provide else None,
    )
