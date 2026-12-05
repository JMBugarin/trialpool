"""Configuration parsing and validation."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from trialpool.config import TrialpoolConfig
from trialpool.provider import TrialpoolSandboxEnvironment, resolve_config

MINIMAL = {"environments": {"default": {"warm_pool": "python-312"}}}


def test_minimal_defaults() -> None:
    config = TrialpoolConfig.model_validate(MINIMAL)
    assert config.transport == "pod-exec"
    assert config.namespace == "default"
    assert config.pool_miss == "record"
    assert config.environments["default"].default_user is None
    assert config.router.sandboxd_token_env == "TRIALPOOL_SANDBOXD_TOKEN"


def test_default_environment_is_required() -> None:
    with pytest.raises(ValidationError, match="must include 'default'"):
        TrialpoolConfig.model_validate({"environments": {"victim": {"warm_pool": "p"}}})


def test_unknown_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        TrialpoolConfig.model_validate({**MINIMAL, "token": "secret"})


@pytest.mark.parametrize("name", ["Bad_Name", "-lead", "trail-", "a" * 64, ""])
def test_names_must_be_dns_labels(name: str) -> None:
    with pytest.raises(ValidationError):
        TrialpoolConfig.model_validate({"environments": {"default": {"warm_pool": name}}})


def test_token_settings_name_variables_not_values() -> None:
    with pytest.raises(ValidationError, match="environment variable name"):
        TrialpoolConfig.model_validate(
            {**MINIMAL, "router": {"sandboxd_token_env": "s3cr3t-value!"}}
        )


def test_gateway_mode_needs_gateway_name() -> None:
    with pytest.raises(ValidationError, match="gateway_name"):
        TrialpoolConfig.model_validate({**MINIMAL, "router": {"mode": "gateway"}})


def test_from_file(tmp_path: Path) -> None:
    path = tmp_path / "trialpool.yaml"
    path.write_text(
        "transport: sandbox-router\n"
        "namespace: evals\n"
        "environments:\n"
        "  default:\n"
        "    warm_pool: python-312\n"
        "    default_user: agent\n"
        "pool_miss: error\n",
        encoding="utf-8",
    )
    config = resolve_config(str(path))
    assert config.transport == "sandbox-router"
    assert config.environments["default"].default_user == "agent"
    assert config.pool_miss == "error"


def test_from_file_rejects_non_mapping(tmp_path: Path) -> None:
    path = tmp_path / "trialpool.yaml"
    path.write_text("- just\n- a list\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        resolve_config(str(path))


def test_missing_config_is_an_error() -> None:
    with pytest.raises(ValueError, match="needs a configuration"):
        resolve_config(None)


def test_config_deserialize_round_trip() -> None:
    config = TrialpoolConfig.model_validate(MINIMAL)
    again = TrialpoolSandboxEnvironment.config_deserialize(config.model_dump())
    assert again == config
