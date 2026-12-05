"""Inspect AI sandbox provider backed by agent-sandbox warm pools.

Select it in a task with ``sandbox=("trialpool", "trialpool.yaml")``. See
DESIGN.md for the contract, the transports and the warm-pool rules.
"""

from importlib.metadata import PackageNotFoundError, version

from trialpool.config import EnvironmentSpec, RouterSettings, TrialpoolConfig
from trialpool.errors import (
    ConfigurationError,
    InfraError,
    PoolMissError,
    TransportError,
    TrialpoolError,
)

try:
    __version__ = version("trialpool")
except PackageNotFoundError:  # pragma: no cover - only when run from a bare checkout
    __version__ = "0.0.0"

__all__ = [
    "ConfigurationError",
    "EnvironmentSpec",
    "InfraError",
    "PoolMissError",
    "RouterSettings",
    "TransportError",
    "TrialpoolConfig",
    "TrialpoolError",
    "__version__",
]
