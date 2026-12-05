"""Infrastructure errors stay distinct from command outcomes."""

from inspect_ai.util import SandboxUnavailableError

from trialpool.errors import (
    ConfigurationError,
    InfraError,
    PoolMissError,
    TransportError,
    TrialpoolError,
)


def test_transport_error_is_sandbox_unavailable() -> None:
    error = TransportError("session ended without a result")
    assert isinstance(error, SandboxUnavailableError)
    assert isinstance(error, InfraError)
    assert error.phase == "exec"
    assert error.kind == "session_lost"
    # The outcome of a lost session is unknown, so it is never replayed.
    assert not error.retryable


def test_transport_error_carries_its_phase() -> None:
    error = TransportError("read stream reset", phase="file", kind="reset", retryable=True)
    assert (error.phase, error.kind, error.retryable) == ("file", "reset", True)


def test_pool_miss_is_infra_not_unavailable() -> None:
    error = PoolMissError("claim bound to a cold sandbox", reason="cold_created")
    assert isinstance(error, InfraError)
    assert not isinstance(error, SandboxUnavailableError)
    assert (error.phase, error.kind, error.reason) == ("bind", "pool_miss", "cold_created")
    assert not error.retryable


def test_configuration_error_is_not_infra() -> None:
    error = ConfigurationError("label domain not in the controller allowlist")
    assert isinstance(error, TrialpoolError)
    assert not isinstance(error, InfraError)
