"""Provider configuration.

Inspect records the sandbox configuration in the evaluation log, so the
configuration never holds secrets. Tokens are read from environment variables
whose names the configuration gives.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

CONFIG_FILES = ("trialpool.yaml", "trialpool.yml")


def _dns_label(value: str, field: str) -> str:
    if not _DNS_LABEL.match(value):
        raise ValueError(f"{field} must be a DNS-1123 label, got {value!r}")
    return value


class EnvironmentSpec(BaseModel):
    """One named sandbox of a sample, served from one warm pool."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    warm_pool: str
    """Name of the ``SandboxWarmPool`` that serves this environment."""

    container: str | None = None
    """Container to run commands in. Defaults to the pod's first container."""

    default_user: str | None = None
    """User for calls that pass no ``user``. ``None`` runs as the container's
    own user. A non-root default with a root container is the hardened setup:
    the agent runs unprivileged and ``user="root"`` stays available to setup
    and scoring code."""

    @field_validator("warm_pool")
    @classmethod
    def _check_pool(cls, value: str) -> str:
        return _dns_label(value, "warm_pool")


class RouterSettings(BaseModel):
    """Connection to sandboxd through the agent-sandbox router."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["tunnel", "in-cluster", "gateway"] = "tunnel"
    """``tunnel`` port-forwards to the router Service (never to a sandbox
    pod); ``in-cluster`` dials the router or pod from inside the cluster;
    ``gateway`` goes through a Gateway in front of the router."""

    router_namespace: str = "agent-sandbox-system"
    gateway_name: str | None = None
    gateway_namespace: str | None = None
    rest_port: int = Field(default=8080, ge=1, le=65535)
    grpc_port: int = Field(default=9090, ge=1, le=65535)

    sandboxd_token_env: str | None = "TRIALPOOL_SANDBOXD_TOKEN"  # noqa: S105 - a variable name
    """Environment variable that holds the ``X-Sandboxd-Token`` value."""

    router_token_env: str | None = None
    """Environment variable that holds the router's bearer token
    (``Authorization``; the router strips it before forwarding)."""

    @field_validator("sandboxd_token_env", "router_token_env")
    @classmethod
    def _check_env_name(cls, value: str | None) -> str | None:
        if value is not None and not _ENV_NAME.match(value):
            raise ValueError(f"not an environment variable name: {value!r}")
        return value

    @model_validator(mode="after")
    def _check_gateway(self) -> Self:
        if self.mode == "gateway" and not self.gateway_name:
            raise ValueError("router.gateway_name is required when router.mode is 'gateway'")
        return self


class TrialpoolConfig(BaseModel):
    """Configuration for the ``trialpool`` sandbox type."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    transport: Literal["pod-exec", "sandbox-router"] = "pod-exec"
    namespace: str = "default"
    kube_context: str | None = None

    environments: dict[str, EnvironmentSpec]
    """Named sandboxes per sample. ``default`` is required and is returned
    first from ``sample_init``."""

    pool_miss: Literal["record", "error"] = "record"
    """What a claim not served from the warm pool does. ``record`` keeps the
    cold sandbox and records ``warm_hit=false``; ``error`` fails the sample
    with ``PoolMissError``. Warm benchmark arms use ``error``."""

    ready_timeout_s: float = Field(default=180.0, gt=0)
    exec_concurrency: int = Field(default=64, ge=1)
    """Upper bound on concurrent exec streams per process."""

    router: RouterSettings = RouterSettings()

    claim_labels: dict[str, str] = Field(default_factory=dict)
    """Extra labels for every claim (for example a Kueue queue name)."""

    @field_validator("namespace")
    @classmethod
    def _check_namespace(cls, value: str) -> str:
        return _dns_label(value, "namespace")

    @field_validator("environments")
    @classmethod
    def _check_environments(cls, value: dict[str, EnvironmentSpec]) -> dict[str, EnvironmentSpec]:
        if "default" not in value:
            raise ValueError("environments must include 'default'")
        for name in value:
            _dns_label(name, "environment name")
        return value

    @classmethod
    def from_file(cls, path: str | Path) -> TrialpoolConfig:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"{path}: expected a mapping at the top level")
        return cls.model_validate(data)
