"""End-to-end tests run against the kind cluster made by ``dev/kind-up.sh``.

They need ``TRIALPOOL_E2E=1`` and ``TRIALPOOL_E2E_KUBECONFIG``.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio

from tests.e2e.kind_cluster import RUN_LABEL, kubeconfig, kubectl
from tests.strict_skips import Allowed, guard
from trialpool.kube import KubeAccess


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if os.environ.get("TRIALPOOL_E2E") == "1":
        return
    skip = pytest.mark.skip(reason="set TRIALPOOL_E2E=1 to run against the kind cluster")
    for item in items:
        if "tests/e2e/" in str(item.path):
            item.add_marker(skip)


# Only upstream's root-read case may skip.
_ROOT_READ = Allowed("setup", "root can read files without read bits")
pytest_runtest_makereport, pytest_make_collect_report = guard(
    "TRIALPOOL_E2E",
    {
        "tests/e2e/test_self_check_podexec.py::test_read_file_not_allowed[debian-root]": _ROOT_READ,
        "tests/e2e/test_provider_podexec.py::test_read_file_not_allowed[debian-root]": _ROOT_READ,
    },
)


@pytest.fixture(scope="module")
def kubeconfig_env() -> Iterator[None]:
    """The provider reads the current context of ``KUBECONFIG``, as Inspect runs it."""
    previous = os.environ.get("KUBECONFIG")
    os.environ["KUBECONFIG"] = kubeconfig()
    yield
    if previous is None:
        os.environ.pop("KUBECONFIG", None)
    else:
        os.environ["KUBECONFIG"] = previous


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def kube() -> AsyncIterator[KubeAccess]:
    access = await KubeAccess.load(config_file=kubeconfig())
    yield access
    await access.aclose()


@pytest.fixture(scope="session", autouse=True)
def _remove_leftover_sandboxes() -> Iterator[None]:
    yield
    if os.environ.get("TRIALPOOL_E2E") == "1":
        selector = "=".join(RUN_LABEL)
        kubectl(
            "delete",
            "sandbox,sandboxwarmpool,sandboxtemplate",
            "-l",
            selector,
            "--wait=false",
            check=False,
        )
