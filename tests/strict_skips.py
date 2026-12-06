"""Unexpected skips fail an enabled suite (DESIGN.md, section 17).

pytest counts a skip as a success, so a suite whose fixtures skipped by
surprise would still pass. Once a suite is enabled, only the skips its
configurations name may happen, each in its phase and with its exact
reason; any other skip of a test, and any skip of a whole module at
collection, is reported as a failure. Expected failures are left alone and
stay strict.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Generator, Mapping
from typing import NamedTuple

import pytest

ReportHook = Callable[
    [pytest.Item, pytest.CallInfo[None]], Generator[None, pytest.TestReport, pytest.TestReport]
]
CollectHook = Callable[
    [pytest.Collector], Generator[None, pytest.CollectReport, pytest.CollectReport]
]


class Allowed(NamedTuple):
    """A skip a suite expects."""

    #: The phase that skips: ``setup`` for a fixture, ``call`` for the body.
    when: str
    #: The reason exactly as given to ``pytest.skip``.
    reason: str


def _reason(report: pytest.TestReport | pytest.CollectReport) -> str:
    longrepr = report.longrepr
    text = longrepr[2] if isinstance(longrepr, tuple) else str(longrepr)
    return text.removeprefix("Skipped: ")


def guard(enabled_by: str, expected: Mapping[str, Allowed]) -> tuple[ReportHook, CollectHook]:
    """``pytest_runtest_makereport`` and ``pytest_make_collect_report``
    wrappers for one suite's conftest.

    They apply while the environment variable ``enabled_by`` is ``1``.
    ``expected`` maps the test node IDs, relative to the repository root,
    that may skip to the one skip each may report.
    """
    allowed = dict(expected)

    def enabled() -> bool:
        return os.environ.get(enabled_by) == "1"

    def fail(report: pytest.TestReport | pytest.CollectReport) -> None:
        longrepr = report.longrepr
        reason = longrepr[2] if isinstance(longrepr, tuple) else str(longrepr)
        report.outcome = "failed"
        report.longrepr = f"unexpected skip while {enabled_by}=1: {reason}"

    # tryfirst makes these the outermost wrappers, so they see the final
    # report, after expected failures have been marked.
    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_makereport(
        item: pytest.Item, call: pytest.CallInfo[None]
    ) -> Generator[None, pytest.TestReport, pytest.TestReport]:
        report = yield
        if enabled() and report.skipped and not hasattr(report, "wasxfail"):
            want = allowed.get(item.nodeid)
            if want is None or Allowed(report.when, _reason(report)) != want:
                fail(report)
        return report

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_make_collect_report(
        collector: pytest.Collector,
    ) -> Generator[None, pytest.CollectReport, pytest.CollectReport]:
        report = yield
        if enabled() and report.skipped:
            fail(report)
        return report

    return pytest_runtest_makereport, pytest_make_collect_report
