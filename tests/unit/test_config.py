"""Configuration parsing and validation."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from trialpool.config import LABEL_DOMAIN, RouterSettings, TrialpoolConfig
from trialpool.provider import TrialpoolSandboxEnvironment, resolve_config

MINIMAL = {"environments": {"default": {"warm_pool": "python-312"}}}


def test_minimal_defaults() -> None:
    config = TrialpoolConfig.model_validate(MINIMAL)
    assert config.transport == "pod-exec"
    assert config.namespace == "default"
    assert config.pool_miss == "error"
    assert config.launcher_path == "/.trialpool/launcher"
    assert config.sandbox_lifetime_s == 14_400
    assert config.router is None
    env = config.environments["default"]
    assert env.default_user is None
    assert env.working_dir is None
    assert env.no_new_privs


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


def test_router_transport_needs_router_section() -> None:
    with pytest.raises(ValidationError, match="needs a 'router' section"):
        TrialpoolConfig.model_validate({**MINIMAL, "transport": "sandbox-router"})


def test_router_defaults() -> None:
    router = RouterSettings(signing_key_id="k1")
    assert router.mode == "tunnel"
    assert router.auth == "scoped-token"
    assert router.grpc_port == 9090
    assert router.sandboxd_token_env == "TRIALPOOL_SANDBOXD_TOKEN"


@pytest.mark.parametrize("mode", ["in-cluster", "pod-tunnel", "direct"])
def test_router_modes_that_bypass_the_router_do_not_exist(mode: str) -> None:
    with pytest.raises(ValidationError):
        RouterSettings.model_validate({"mode": mode, "auth": "none"})


def test_token_settings_name_variables_not_values() -> None:
    with pytest.raises(ValidationError, match="environment variable name"):
        RouterSettings(auth="none", sandboxd_token_env="s3cr3t-value!")


def test_gateway_mode_needs_gateway_name() -> None:
    with pytest.raises(ValidationError, match="gateway_name"):
        RouterSettings(mode="gateway", auth="none")


def test_tunnel_mode_has_no_tls() -> None:
    with pytest.raises(ValidationError, match="tunnel"):
        RouterSettings(mode="tunnel", tls=True, auth="none")


def test_scoped_token_needs_key_id() -> None:
    with pytest.raises(ValidationError, match="signing_key_id"):
        RouterSettings()


def test_bearer_needs_token_variable() -> None:
    with pytest.raises(ValidationError, match="router_token_env"):
        RouterSettings(auth="bearer")


@pytest.mark.parametrize(
    "key",
    [
        f"{LABEL_DOMAIN}/run-id",
        f"sub.{LABEL_DOMAIN}/x",
        "Bad Key",
        "UPPER.example.com/x",
        "a" * 64,
    ],
)
def test_claim_labels_reject_reserved_and_invalid_keys(key: str) -> None:
    with pytest.raises(ValidationError):
        TrialpoolConfig.model_validate({**MINIMAL, "claim_labels": {key: "v"}})


def test_claim_labels_reject_invalid_values() -> None:
    with pytest.raises(ValidationError, match="invalid label value"):
        TrialpoolConfig.model_validate({**MINIMAL, "claim_labels": {"team": "has space"}})


def test_claim_labels_accept_valid_labels() -> None:
    config = TrialpoolConfig.model_validate(
        {**MINIMAL, "claim_labels": {"example.com/team": "evals", "tier": ""}}
    )
    assert config.claim_labels == {"example.com/team": "evals", "tier": ""}


@pytest.mark.parametrize("path", ["relative/dir", "", "/nul\0byte"])
def test_paths_must_be_absolute(path: str) -> None:
    with pytest.raises(ValidationError, match="absolute path"):
        TrialpoolConfig.model_validate(
            {"environments": {"default": {"warm_pool": "p", "working_dir": path}}}
        )
    with pytest.raises(ValidationError, match="absolute path"):
        TrialpoolConfig.model_validate({**MINIMAL, "launcher_path": path})


def test_from_file(tmp_path: Path) -> None:
    path = tmp_path / "trialpool.yaml"
    path.write_text(
        "transport: sandbox-router\n"
        "namespace: evals\n"
        "environments:\n"
        "  default:\n"
        "    warm_pool: python-312\n"
        "    default_user: agent\n"
        "pool_miss: record\n"
        "router:\n"
        "  mode: service\n"
        "  auth: none\n",
        encoding="utf-8",
    )
    config = resolve_config(str(path))
    assert config.transport == "sandbox-router"
    assert config.environments["default"].default_user == "agent"
    assert config.pool_miss == "record"
    assert config.router is not None
    assert config.router.mode == "service"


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
