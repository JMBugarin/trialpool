"""Provider configuration.

Inspect records the sandbox configuration in the evaluation log, so the
configuration never holds secrets. Tokens and keys are read from environment
variables whose names the configuration gives.
"""

from __future__ import annotations

import re
from pathlib import Path, PurePosixPath
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
_DNS_SUBDOMAIN = re.compile(
    r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*"
)
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LABEL_NAME = re.compile(r"^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)$")
_LABEL_VALUE = re.compile(r"^(([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?)$")
_KEY_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")

CONFIG_FILES = ("trialpool.yaml", "trialpool.yml")

LABEL_DOMAIN = "trialpool.sandbox.users.io"
"""Prefix of every label and annotation Trialpool owns. It is a subdomain of
``sandbox.users.io``, which agent-sandbox's default label allowlist accepts
for ``additionalPodMetadata``."""


def _dns_label(value: str, field: str) -> str:
    if not _DNS_LABEL.fullmatch(value):
        raise ValueError(f"{field} must be a DNS-1123 label, got {value!r}")
    return value


def _dns_name(value: str, field: str, *, hostname: bool = False) -> str:
    if (
        len(value) > 253
        or not _DNS_SUBDOMAIN.fullmatch(value)
        or (hostname and any(len(label) > 63 for label in value.split(".")))
    ):
        raise ValueError(f"{field} must be a DNS name, got {value!r}")
    return value


def _absolute_path(value: str, field: str) -> str:
    if "\0" in value or not PurePosixPath(value).is_absolute():
        raise ValueError(f"{field} must be an absolute path, got {value!r}")
    return value


def _check_label_key(key: str) -> None:
    prefix, slash, name = key.rpartition("/")
    if slash:
        _dns_name(prefix, "label key prefix")
    if not _LABEL_NAME.fullmatch(name):
        raise ValueError(f"invalid label key: {key!r}")
    if prefix == LABEL_DOMAIN or prefix.endswith("." + LABEL_DOMAIN):
        raise ValueError(f"label keys under {LABEL_DOMAIN} are reserved: {key!r}")


class EnvironmentSpec(BaseModel):
    """One named sandbox of a sample, served from one warm pool."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    warm_pool: str
    """Name of the ``SandboxWarmPool`` that serves this environment."""

    container: str | None = None
    """Container to run commands in. Defaults to the pod's first container.
    It must mount the launcher volume."""

    default_user: str | None = None
    """User for calls that pass no ``user``. ``None`` runs as the container's
    own user. A non-root default with a root container is the hardened setup:
    the agent runs unprivileged and ``user="root"`` stays available to setup
    and scoring code. ``sample_init`` fails if the user cannot be enforced."""

    working_dir: str | None = None
    """The per-sample working directory. Defaults to the template's pinned
    task-container working directory."""

    connect_argv: tuple[str, ...] = ("/bin/sh", "-i")
    """Interactive program to run for ``connection()``, by absolute path."""

    no_new_privs: bool = True
    """Set ``no_new_privs`` for commands that run as a non-root user, so
    setuid binaries cannot raise their privileges. Turn it off only for tasks
    that need setuid binaries (the ``setuid`` profile)."""

    @field_validator("warm_pool")
    @classmethod
    def _check_pool(cls, value: str) -> str:
        return _dns_label(value, "warm_pool")

    @field_validator("container")
    @classmethod
    def _check_container(cls, value: str | None) -> str | None:
        return None if value is None else _dns_label(value, "container")

    @field_validator("working_dir")
    @classmethod
    def _check_working_dir(cls, value: str | None) -> str | None:
        return None if value is None else _absolute_path(value, "working_dir")

    @field_validator("connect_argv")
    @classmethod
    def _check_connect_argv(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or any("\0" in arg for arg in value):
            raise ValueError("connect_argv must contain a program and NUL-free arguments")
        _absolute_path(value[0], "connect_argv[0]")
        return value


class RouterSettings(BaseModel):
    """Connection to sandboxd through the agent-sandbox router.

    Every mode goes through ``sandbox-router-svc``. Nothing here can dial a
    sandbox pod directly.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["tunnel", "service", "gateway"] = "tunnel"
    """``tunnel`` port-forwards to the router Service (never to a sandbox
    pod); ``service`` dials the router Service's cluster DNS name from inside
    the cluster; ``gateway`` goes through a Gateway in front of the router."""

    router_namespace: str = "agent-sandbox-system"
    cluster_domain: str = "cluster.local"

    tls: bool = False
    """Select the router Service's TLS listener in ``service`` mode.
    ``gateway`` uses TLS implicitly."""

    tls_server_name: str | None = None
    tls_ca_file: str | None = None
    """CA bundle used to verify the router or Gateway. Defaults to the system
    trust store."""

    gateway_name: str | None = None
    gateway_namespace: str | None = None
    gateway_port: int = Field(default=443, ge=1, le=65535, strict=True)

    grpc_port: int = Field(default=9090, ge=1, le=65535, strict=True)
    """sandboxd's gRPC port in the sandbox pod (sent as ``x-sandbox-port``),
    not the router's port. Must match the deployed listener and ingress rule."""

    auth: Literal["scoped-token", "bearer", "none"] = "scoped-token"
    """Router authentication: a scoped token per Sandbox minted from a
    signing key, a static bearer token, or none (kind CI only)."""

    sandboxd_token_env: str = "TRIALPOOL_SANDBOXD_TOKEN"  # noqa: S105 - a variable name
    """Environment variable holding the seed for per-Pod ``x-sandboxd-token`` values."""

    router_token_env: str | None = None
    """Environment variable that holds the router bearer token (``bearer``
    auth). The router consumes and strips it."""

    signing_key_env: str | None = "TRIALPOOL_ROUTER_SIGNING_KEY"
    """Environment variable that holds the Ed25519 signing key for scoped
    tokens (``scoped-token`` auth)."""

    signing_key_id: str | None = None
    """Key ID (``kid``) of that signing key, as the router's verification key
    set names it."""

    @field_validator("sandboxd_token_env", "router_token_env", "signing_key_env")
    @classmethod
    def _check_env_names(cls, value: str | None) -> str | None:
        if value is not None and not _ENV_NAME.fullmatch(value):
            raise ValueError(f"not an environment variable name: {value!r}")
        return value

    @field_validator("router_namespace")
    @classmethod
    def _check_router_namespace(cls, value: str) -> str:
        return _dns_label(value, "router_namespace")

    @field_validator("gateway_namespace")
    @classmethod
    def _check_gateway_namespace(cls, value: str | None) -> str | None:
        return None if value is None else _dns_label(value, "gateway_namespace")

    @field_validator("gateway_name")
    @classmethod
    def _check_gateway_name(cls, value: str | None) -> str | None:
        return None if value is None else _dns_name(value, "gateway_name")

    @field_validator("cluster_domain", "tls_server_name")
    @classmethod
    def _check_hostname(cls, value: str | None) -> str | None:
        return None if value is None else _dns_name(value, "router hostname", hostname=True)

    @field_validator("signing_key_id")
    @classmethod
    def _check_key_id(cls, value: str | None) -> str | None:
        if value is not None and not _KEY_ID.fullmatch(value):
            raise ValueError("signing_key_id must contain 1 to 128 letters, digits, '-' or '_'")
        return value

    @field_validator("tls_ca_file")
    @classmethod
    def _check_ca_file(cls, value: str | None) -> str | None:
        return None if value is None else _absolute_path(value, "tls_ca_file")

    @model_validator(mode="after")
    def _check_mode_and_auth(self) -> Self:
        if self.mode == "gateway":
            if not self.gateway_name or not self.tls_server_name:
                raise ValueError(
                    "gateway mode requires router.gateway_name and router.tls_server_name"
                )
            if self.auth == "none":
                raise ValueError("gateway mode requires router authentication")
        elif (
            self.gateway_name is not None
            or self.gateway_namespace is not None
            or self.gateway_port != 443
        ):
            raise ValueError("router gateway fields require gateway mode")
        plaintext = self.mode == "tunnel" or (self.mode == "service" and not self.tls)
        if plaintext and (
            self.tls or self.tls_server_name is not None or self.tls_ca_file is not None
        ):
            raise ValueError(f"router TLS settings require a TLS listener in {self.mode} mode")
        if self.mode == "service":
            _dns_name(
                f"sandbox-router-svc.{self.router_namespace}.svc.{self.cluster_domain}",
                "router Service hostname",
                hostname=True,
            )
        if self.auth == "bearer" and not self.router_token_env:
            raise ValueError("router.router_token_env is required when router.auth is 'bearer'")
        if self.auth == "scoped-token" and not (self.signing_key_env and self.signing_key_id):
            raise ValueError(
                "router.signing_key_env and router.signing_key_id are required when "
                "router.auth is 'scoped-token'"
            )
        return self


class TrialpoolConfig(BaseModel):
    """Configuration for the ``trialpool`` sandbox type."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    transport: Literal["pod-exec", "sandbox-router"] = "pod-exec"
    namespace: str = "default"
    kube_context: str | None = None

    isolation_profile: Literal["contract", "hardened", "setuid", "kind-test"] = "contract"
    """Select ``hardened`` for untrusted workloads. ``kind-test`` alone can
    use a router with relaxed authentication, on a verified disposable kind cluster."""

    environments: dict[str, EnvironmentSpec]
    """Named sandboxes per sample. ``default`` is required and is returned
    first from ``sample_init``."""

    pool_miss: Literal["error", "record"] = "error"
    """What a claim not served warm does. ``error`` deletes the claim and
    fails the sample with ``PoolMissError``; ``record`` keeps the cold
    sandbox and records ``warm_hit=false`` with the reason."""

    launcher_path: str = "/.trialpool/launcher"
    """Where the pod template mounts the launcher binary."""

    ready_timeout_s: float = Field(default=180.0, gt=0, allow_inf_nan=False)
    connect_timeout_s: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    file_timeout_s: float = Field(default=300.0, gt=0, allow_inf_nan=False)
    """Base deadline for one file operation; one second per MiB of payload is
    added."""

    sandbox_lifetime_s: int = Field(default=14_400, ge=300)
    """Claims expire this long after creation (``shutdownTime``, with
    ``shutdownPolicy: Delete``), so a dead driver leaks nothing for longer.
    Must exceed the longest sample."""

    exec_concurrency: int = Field(default=64, ge=1)
    """Upper bound on concurrent launcher sessions per process."""

    router: RouterSettings | None = None
    """Required for the ``sandbox-router`` transport, unused otherwise."""

    claim_labels: dict[str, str] = Field(default_factory=dict)
    """Extra labels for the claim objects. They do not reach pods; a Kueue
    queue label belongs on the SandboxTemplate's pod template."""

    @field_validator("namespace")
    @classmethod
    def _check_namespace(cls, value: str) -> str:
        return _dns_label(value, "namespace")

    @field_validator("kube_context")
    @classmethod
    def _check_kube_context(cls, value: str | None) -> str | None:
        if value is not None and (
            not value or value != value.strip() or any(not char.isprintable() for char in value)
        ):
            raise ValueError("kube_context must be a non-empty kubeconfig context name")
        return value

    @field_validator("launcher_path")
    @classmethod
    def _check_launcher_path(cls, value: str) -> str:
        return _absolute_path(value, "launcher_path")

    @field_validator("environments")
    @classmethod
    def _check_environments(cls, value: dict[str, EnvironmentSpec]) -> dict[str, EnvironmentSpec]:
        if "default" not in value:
            raise ValueError("environments must include 'default'")
        for name in value:
            _dns_label(name, "environment name")
        return value

    @field_validator("claim_labels")
    @classmethod
    def _check_claim_labels(cls, value: dict[str, str]) -> dict[str, str]:
        for key, label in value.items():
            _check_label_key(key)
            if not _LABEL_VALUE.fullmatch(label):
                raise ValueError(f"invalid label value for {key!r}: {label!r}")
        return value

    @model_validator(mode="after")
    def _check_router(self) -> Self:
        if self.transport == "sandbox-router" and self.router is None:
            raise ValueError("the sandbox-router transport needs a 'router' section")
        if self.router is not None:
            if self.router.auth == "none" and self.isolation_profile != "kind-test":
                raise ValueError("router.auth='none' requires isolation_profile='kind-test'")
            if (
                self.isolation_profile in ("hardened", "setuid")
                and self.router.auth != "scoped-token"
            ):
                raise ValueError(
                    "the hardened and setuid profiles require scoped router authentication"
                )
        for name, env in self.environments.items():
            if self.isolation_profile in ("hardened", "setuid"):
                if (
                    not env.default_user
                    or env.default_user == "root"
                    or not env.default_user.strip("0")
                ):
                    raise ValueError(f"environment {name!r} requires a non-root default_user")
                if env.no_new_privs != (self.isolation_profile == "hardened"):
                    raise ValueError(f"environment {name!r} has incompatible no_new_privs")
        return self

    @classmethod
    def from_file(cls, path: str | Path) -> TrialpoolConfig:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"{path}: expected a mapping at the top level")
        return cls.model_validate(data)
