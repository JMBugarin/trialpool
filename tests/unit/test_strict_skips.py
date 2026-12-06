"""The skip guard for enabled suites (DESIGN.md, section 17)."""

from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]

CONFTEST = """
from tests.strict_skips import guard

pytest_runtest_makereport, pytest_make_collect_report = guard(
    "TP_SKIP_GUARD", {"test_suite.py::test_allowed[a]"}
)
"""

SUITE = """
import pytest

@pytest.mark.parametrize("p", ["a", "b"])
def test_allowed(p):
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
    # Skips in a fixture or from a mark fail setup, which pytest counts as
    # errors. The strict XPASS is pytest's own failure.
    result.assert_outcomes(passed=1, skipped=1, failed=3, errors=2, xfailed=1)
    result.stdout.fnmatch_lines(["*unexpected skip while TP_SKIP_GUARD=1: Skipped: surprise*"])
    assert result.ret == pytest.ExitCode.TESTS_FAILED


def test_disabled_suites_skip_freely(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TP_SKIP_GUARD", raising=False)
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(test_suite=SUITE)
    result = pytester.runpytest("-p", "no:cacheprovider", "-p", "no:asyncio")
    result.assert_outcomes(passed=1, skipped=5, failed=1, xfailed=1)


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
