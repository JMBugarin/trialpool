"""The package registers with Inspect and declares the contract's signatures."""

import inspect
from importlib.metadata import entry_points
from typing import Literal

import pytest

from trialpool.provider import TrialpoolSandboxEnvironment


def test_entry_point_is_declared() -> None:
    names = {ep.name: ep.value for ep in entry_points(group="inspect_ai")}
    assert names.get("trialpool") == "trialpool._registry"


def test_inspect_resolves_sandbox_type() -> None:
    from inspect_ai._util.entrypoints import ensure_entry_points
    from inspect_ai.util._sandbox.registry import registry_find_sandboxenv

    ensure_entry_points()
    assert registry_find_sandboxenv("trialpool") is TrialpoolSandboxEnvironment


@pytest.mark.parametrize("method", ["read_file", "write_file", "connection"])
def test_user_is_keyword_only(method: str) -> None:
    parameter = inspect.signature(getattr(TrialpoolSandboxEnvironment, method)).parameters["user"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is None


def test_exec_user_is_named_with_default() -> None:
    parameter = inspect.signature(TrialpoolSandboxEnvironment.exec).parameters["user"]
    assert parameter.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )
    assert parameter.default is None


@pytest.mark.parametrize("operation", ["read_file", "write_file"])
def test_inspect_sees_file_user_support(operation: Literal["read_file", "write_file"]) -> None:
    env = object.__new__(TrialpoolSandboxEnvironment)
    assert env._supports_file_user(operation)


def test_config_files() -> None:
    assert TrialpoolSandboxEnvironment.config_files() == ["trialpool.yaml", "trialpool.yml"]
