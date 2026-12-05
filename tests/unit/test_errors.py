"""Infrastructure errors stay distinct from command outcomes."""

from inspect_ai.util import SandboxUnavailableError

from trialpool.errors import InfraError, PoolMissError, TransportError


def test_transport_error_is_sandbox_unavailable() -> None:
    error = TransportError("exec stream closed without a status")
    assert isinstance(error, SandboxUnavailableError)
    assert isinstance(error, InfraError)
    assert error.phase == "exec"
    assert error.retryable


def test_pool_miss_is_infra_not_unavailable() -> None:
    error = PoolMissError("claim bound to a cold sandbox")
    assert isinstance(error, InfraError)
    assert not isinstance(error, SandboxUnavailableError)
    assert error.phase == "claim"
