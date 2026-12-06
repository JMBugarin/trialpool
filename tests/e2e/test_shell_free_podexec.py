"""The shell-free subset over the pod-exec transport (DESIGN.md, 17).

The cases from ``tests/contract/test_shell_free.py`` run unchanged against a
Sandbox whose task container is ``registry.k8s.io/pause`` with its own
entrypoint under ``launcher boot``, started as root as a hardened template
starts it (the image's USER cannot create the instance record).
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from tests.contract.docker_launcher import ContractSandbox
from tests.contract.test_shell_free import (
    test_command_timeout_is_contained,
    test_files_and_noexec,
    test_missing_cwd,
    test_missing_program,
    test_runs_the_image_program,
    test_users_without_passwd_are_unsupported,
)
from tests.e2e.kind_cluster import PAUSE, KindSandbox, open_sandbox
from trialpool.kube import KubeAccess

pytestmark = pytest.mark.asyncio(loop_scope="module")

__all__ = [
    "test_command_timeout_is_contained",
    "test_files_and_noexec",
    "test_missing_cwd",
    "test_missing_program",
    "test_runs_the_image_program",
    "test_users_without_passwd_are_unsupported",
]


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env(kube: KubeAccess) -> AsyncIterator[ContractSandbox]:
    box = KindSandbox.create(
        PAUSE, container_security={"runAsUser": 0, "runAsGroup": 0}, entrypoint=["/pause"]
    )
    try:
        sandbox = await open_sandbox(box, kube, default_user=None, workdir="/")
        yield sandbox
        assert sandbox.core.fenced is None, sandbox.core.fenced
    finally:
        box.delete()
