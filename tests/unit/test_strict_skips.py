"""The skip guard for enabled suites (DESIGN.md, section 17)."""

from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]

CONFTEST = """
from tests.strict_skips import Allowed, guard

pytest_runtest_makereport, pytest_make_collect_report = guard(
    "TP_SKIP_GUARD",
    {
        "test_suite.py::test_allowed[a]": Allowed("setup", "known"),
        "test_suite.py::test_wrong_reason": Allowed("setup", "known"),
        "test_suite.py::test_wrong_phase": Allowed("setup", "known"),
    },
)
"""

SUITE = """
import pytest

@pytest.fixture
def known():
    pytest.skip("known")

@pytest.fixture
def other():
    pytest.skip("other")

@pytest.mark.parametrize("p", ["a", "b"])
def test_allowed(p, known):
    pass

def test_wrong_reason(other):
    pass

def test_wrong_phase():
    pytest.skip("known")

def test_surprise():
    pytest.skip("surprise")

@pytest.fixture
def fx():
    pytest.skip("from a fixture")

def test_fixture(fx):
    pass

@pytest.mark.skipif(True, reason="a condition")
def test_condition():
    pass

@pytest.mark.xfail(strict=True)
def test_expected_failure():
    assert False

@pytest.mark.xfail(strict=True)
def test_unexpected_pass():
    pass

def test_ok():
    pass
"""


def test_only_named_skips_pass(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TP_SKIP_GUARD", "1")
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(test_suite=SUITE)
    result = pytester.runpytest("-p", "no:cacheprovider", "-p", "no:asyncio")
    # Only test_allowed[a] skips: its ID, phase and reason are all named. A
    # skip in a fixture or from a mark fails setup, which pytest counts as
    # an error. The strict XPASS is pytest's own failure.
    result.assert_outcomes(passed=1, skipped=1, failed=3, errors=4, xfailed=1)
    assert result.ret == pytest.ExitCode.TESTS_FAILED
    reports = pytester.inline_run("-p", "no:cacheprovider", "-p", "no:asyncio")
    refused = {
        (r.nodeid.split("::")[1], r.when): str(r.longrepr)
        for r in reports.getreports("pytest_runtest_logreport")
        if r.failed and "unexpected skip" in str(r.longrepr)
    }
    prefix = "unexpected skip while TP_SKIP_GUARD=1: Skipped: "
    assert refused == {
        ("test_allowed[b]", "setup"): prefix + "known",
        ("test_wrong_reason", "setup"): prefix + "other",
        ("test_wrong_phase", "call"): prefix + "known",
        ("test_surprise", "call"): prefix + "surprise",
        ("test_fixture", "setup"): prefix + "from a fixture",
        ("test_condition", "setup"): prefix + "a condition",
    }


def test_disabled_suites_skip_freely(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TP_SKIP_GUARD", raising=False)
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(test_suite=SUITE)
    result = pytester.runpytest("-p", "no:cacheprovider", "-p", "no:asyncio")
    result.assert_outcomes(passed=1, skipped=7, failed=1, xfailed=1)


MODULE_SKIP = """
import pytest

pytest.skip("the whole module", allow_module_level=True)

def test_never_runs():
    pass
"""


def test_module_level_skips_fail_collection(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TP_SKIP_GUARD", "1")
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(test_module=MODULE_SKIP)
    result = pytester.runpytest("-p", "no:cacheprovider", "-p", "no:asyncio")
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*unexpected skip while TP_SKIP_GUARD=1*the whole module*"])
    assert result.ret != pytest.ExitCode.OK
