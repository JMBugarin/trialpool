"""Contract tests run the real launcher in local containers.

They need ``TRIALPOOL_CONTRACT=1``, a docker CLI whose current context runs
Linux containers, and either ``TRIALPOOL_LAUNCHER_BINARY`` or a Go toolchain.
``TRIALPOOL_CONTRACT_RUNTIME`` selects a Docker runtime such as ``runsc``.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.contract.docker_launcher import RUN_LABEL, build_launcher, docker
from tests.strict_skips import Allowed, guard


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if os.environ.get("TRIALPOOL_CONTRACT") == "1":
        return
    skip = pytest.mark.skip(reason="set TRIALPOOL_CONTRACT=1 to run launcher contract tests")
    for item in items:
        if "tests/contract/" in str(item.path):
            item.add_marker(skip)


# Only upstream's root-read case may skip.
pytest_runtest_makereport, pytest_make_collect_report = guard(
    "TRIALPOOL_CONTRACT",
    {
        "tests/contract/test_self_check.py::test_read_file_not_allowed[debian-root]": Allowed(
            "setup", "root can read files without read bits"
        )
    },
)


@pytest.fixture(scope="session")
def launcher_binary(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_launcher(tmp_path_factory.mktemp("launcher"))


@pytest.fixture(scope="session", autouse=True)
def _remove_leftover_containers() -> Iterator[None]:
    yield
    if os.environ.get("TRIALPOOL_CONTRACT") == "1":
        # Only this run's containers: runc and runsc suites may run at once.
        ids = docker("ps", "-aq", "--filter", f"label={RUN_LABEL}", check=False).split()
        if ids:
            docker("rm", "-f", *ids, check=False)
