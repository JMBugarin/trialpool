"""Session-core contract cases over the pod-exec transport (DESIGN.md, 13, 17).

The transport-independent cases from ``tests/contract/test_core_contract.py``
run unchanged against a Sandbox on the kind cluster. The start failures are
checked against the real API server: a missing pod, a container the pod
does not have, and an account without ``pods/exec``.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import anyio
import pytest
import pytest_asyncio
import yaml
from inspect_ai.util import SandboxUserUnsupportedError

from tests.contract.docker_launcher import ContractSandbox
from tests.contract.test_core_contract import (
    test_binary_output_decodes_with_replacement,
    test_caller_cancellation_contains_the_command,
    test_concurrent_sessions,
    test_output_keeps_the_tail,
    test_timeout_escalates_to_kill,
)
from tests.e2e.kind_cluster import (
    CONTAINER,
    DEBIAN,
    NAMESPACE,
    KindSandbox,
    kubeconfig,
    kubectl,
    open_sandbox,
)
from trialpool.core import CoreSettings, SandboxCore
from trialpool.errors import TransportError
from trialpool.kube import KubeAccess
from trialpool.transport.base import TransportStartError
from trialpool.transport.podexec import PodExecTransport

pytestmark = pytest.mark.asyncio(loop_scope="module")

__all__ = [
    "test_binary_output_decodes_with_replacement",
    "test_caller_cancellation_contains_the_command",
    "test_concurrent_sessions",
    "test_output_keeps_the_tail",
    "test_timeout_escalates_to_kill",
]

LAUNCHER = "/.trialpool/launcher"


@pytest.fixture(scope="module")
def box() -> Iterator[KindSandbox]:
    sandbox = KindSandbox.create(DEBIAN)
    try:
        yield sandbox
    finally:
        sandbox.delete()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env(box: KindSandbox, kube: KubeAccess) -> AsyncIterator[ContractSandbox]:
    sandbox = await open_sandbox(box, kube, default_user=None, workdir="/")
    yield sandbox
    assert sandbox.core.fenced is None, sandbox.core.fenced


async def test_lifetime_rejects_an_impossible_timeout(box: KindSandbox, kube: KubeAccess) -> None:
    sandbox = await open_sandbox(box, kube, default_user=None, workdir="/", lifetime_s=60)
    with pytest.raises(TransportError) as info:
        await sandbox.exec(["true"], timeout=3600)
    assert info.value.kind == "lifetime_exceeded"
    with pytest.raises(TransportError) as info:
        await sandbox.exec(["true"], timeout=10_000_000_000)
    assert info.value.kind == "lifetime_exceeded"
    assert sandbox.core.fenced is None
    assert (await sandbox.exec(["true"], timeout=5)).success


async def test_unknown_users_and_file_errors(env: ContractSandbox) -> None:
    for call in (
        env.exec(["true"], user="no-such-user"),
        env.read_file("/etc/hostname", user="no-such-user"),
        env.write_file("/tmp/x", "x", user="no-such-user"),
    ):
        with pytest.raises(SandboxUserUnsupportedError):
            await call
    with pytest.raises(FileNotFoundError):
        await env.read_file("/no/such/file")
    with pytest.raises(IsADirectoryError):
        await env.read_file("/etc")
    with pytest.raises(PermissionError):
        await env.read_file("/etc/shadow", user="nobody")
    with pytest.raises(NotADirectoryError):
        await env.write_file("/etc/hostname/x", "x")
    assert env.core.fenced is None


def _transport(kube: KubeAccess, *, pod: str, container: str = CONTAINER) -> PodExecTransport:
    return PodExecTransport(
        kube, namespace=NAMESPACE, pod=pod, container=container, launcher_path=LAUNCHER
    )


@pytest.mark.parametrize("target", ["missing-pod", "missing-container"])
async def test_gone_targets_are_terminal_binding_failures(
    box: KindSandbox, kube: KubeAccess, target: str
) -> None:
    if target == "missing-pod":
        transport = _transport(kube, pod=f"tp-e2e-missing-{uuid.uuid4().hex[:8]}")
    else:
        transport = _transport(kube, pod=box.name, container="not-there")
    with pytest.raises(TransportStartError) as info:
        await transport.start()
    assert (info.value.kind, info.value.retryable) == ("binding", False)
    # The core reports it once, without retrying.
    core = SandboxCore(
        transport,
        CoreSettings(workdir="/"),
        lifetime_deadline=time.monotonic() + 3600,
        limiter=anyio.Semaphore(1),
    )
    with pytest.raises(TransportError) as failed:
        await core.probe(None, first=True)
    assert (failed.value.kind, failed.value.retryable) == ("binding", False)


def _no_exec_kubeconfig(account: str, directory: Path) -> Path:
    """Write a kubeconfig for ``account`` on the kind cluster, with a short token."""
    token = kubectl("create", "token", account, "--duration=10m").strip()
    source = yaml.safe_load(Path(kubeconfig()).read_text())
    cluster = source["clusters"][0]
    config = {
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": [cluster],
        "users": [{"name": account, "user": {"token": token}}],
        "contexts": [{"name": account, "context": {"cluster": cluster["name"], "user": account}}],
        "current-context": account,
    }
    path = directory / "kubeconfig"
    path.write_text(json.dumps(config))
    path.chmod(0o600)
    return path


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def no_exec_kube(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[KubeAccess]:
    """A service account that may not create pods/exec."""
    account = f"tp-e2e-noexec-{uuid.uuid4().hex[:8]}"
    kubectl("create", "serviceaccount", account)
    try:
        path = _no_exec_kubeconfig(account, tmp_path_factory.mktemp("noexec"))
        access = await KubeAccess.load(config_file=str(path))
        yield access
        await access.aclose()
    finally:
        kubectl("delete", "serviceaccount", account, "--ignore-not-found", check=False)


async def test_denied_exec_is_a_terminal_authorization_failure(
    box: KindSandbox, no_exec_kube: KubeAccess
) -> None:
    transport = _transport(no_exec_kube, pod=box.name)
    with pytest.raises(TransportStartError, match="HTTP 403") as info:
        await transport.start()
    assert (info.value.kind, info.value.retryable) == ("authorization", False)
