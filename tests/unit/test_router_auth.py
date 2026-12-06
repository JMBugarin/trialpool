"""Router transport credentials (DESIGN.md, 10.1 and 10.2).

The sandboxd token vectors were computed with the openssl CLI and are shared
with the launcher (``launcher/internal/sandboxd``). The scoped-token vectors
are checked against the pinned router's own authorizer by
``dev/check-router-tokens.sh``.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from trialpool.errors import ConfigurationError
from trialpool.transport import router_auth as ra

VECTORS = Path(__file__).resolve().parents[1] / "vectors"


def load(name: str) -> Any:
    return json.loads((VECTORS / name).read_text())


TOKENS = load("sandboxd_token.json")
SCOPED = load("router_scoped_token.json")


@pytest.mark.parametrize("case", TOKENS["tokens"], ids=lambda c: c["container"][:12])
def test_sandboxd_token_vectors(case: dict[str, str]) -> None:
    seed = ra.decode_seed(case["seed"])
    token = ra.sandboxd_token(seed, case["pod_uid"], case["container"])
    assert token == case["token"]
    assert ra.sandboxd_digest(token) == case["digest"]


@pytest.mark.parametrize("case", TOKENS["seeds"], ids=lambda c: repr(c["text"][-6:]))
def test_seed_vectors(case: dict[str, Any]) -> None:
    if case["valid"]:
        assert len(ra.decode_seed(case["text"])) == ra.SEED_LEN
    else:
        with pytest.raises(ConfigurationError) as exc:
            ra.decode_seed(case["text"])
        assert case["text"].strip() == "" or case["text"].strip() not in str(exc.value)


def test_the_token_context_matches_the_launcher() -> None:
    assert ra.SANDBOXD_TOKEN_CONTEXT.decode() == TOKENS["context"]


@pytest.mark.parametrize("case", SCOPED["cases"], ids=lambda c: c["path"].rsplit("/", 1)[1])
def test_scoped_tokens_reproduce_the_vectors(case: dict[str, Any]) -> None:
    signer = ra.ScopedTokenSigner(ra.decode_b64url(SCOPED["seed"]), SCOPED["key_id"])
    assert signer.public_key == SCOPED["public_key"]
    token = signer.mint(
        namespace=case["namespace"],
        name=case["name"],
        uid=case["uid"],
        port=case["port"],
        path=case["path"],
        now=SCOPED["now"],
    )
    assert token == case["token"]


def test_scoped_token_layout() -> None:
    signer = ra.ScopedTokenSigner(bytes(range(32)), "kid_1")
    token = signer.mint(namespace="ns", name="box", uid="u-1", port=9090, path="/a/B", now=1000.9)
    version, kid, payload, signature = token.split(".")
    assert (version, kid) == ("v2", "kid_1")
    raw = ra.decode_b64url(payload)
    # Go's field order, compact, exp an integer one minute ahead.
    assert raw == (
        b'{"ns":"ns","name":"box","uid":"u-1","port":9090,"method":"POST","path":"/a/B","exp":1060}'
    )
    public = Ed25519PublicKey.from_public_bytes(ra.decode_b64url(signer.public_key))
    public.verify(
        ra.decode_b64url(signature), f"agent-sandbox/scoped-token/v2.kid_1.{payload}".encode()
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"namespace": ""},
        {"name": ""},
        {"uid": ""},
        {"port": 0},
        {"port": 65536},
        {"path": "relative"},
        {"ttl_s": 0},
    ],
)
def test_scoped_token_arguments(kwargs: dict[str, Any]) -> None:
    signer = ra.ScopedTokenSigner(bytes(32), "k")
    args: dict[str, Any] = {"namespace": "ns", "name": "n", "uid": "u", "port": 1, "path": "/p"}
    args.update(kwargs)
    with pytest.raises(ValueError):
        signer.mint(**args)


@pytest.mark.parametrize("kid", ["", "a.b", "a b", "x" * 129, "é"])
def test_key_ids_follow_the_router(kid: str) -> None:
    with pytest.raises(ConfigurationError):
        ra.ScopedTokenSigner(bytes(32), kid)


def test_keys_come_from_the_environment_unechoed(monkeypatch: pytest.MonkeyPatch) -> None:
    good = ra.b64url(bytes(range(32)))
    monkeypatch.setenv("TP_TEST_KEY", good + "\n")
    assert ra.read_env_key("TP_TEST_KEY", "router signing key") == bytes(range(32))
    signer = ra.ScopedTokenSigner.from_env("TP_TEST_KEY", "k1")
    assert signer.key_id == "k1"
    monkeypatch.delenv("TP_TEST_KEY")
    with pytest.raises(ConfigurationError, match="TP_TEST_KEY"):
        ra.read_env_key("TP_TEST_KEY", "router signing key")
    secret = base64.b64encode(bytes(range(32))).decode()  # padded, standard alphabet
    monkeypatch.setenv("TP_TEST_KEY", secret)
    with pytest.raises(ConfigurationError) as exc:
        ra.read_env_key("TP_TEST_KEY", "router signing key")
    assert secret not in str(exc.value)


@pytest.mark.parametrize("text", ["", "A", "AAAA=", "AA+A", "AA/A", "AAB"])
def test_strict_base64url(text: str) -> None:
    if text == "":
        assert ra.decode_b64url(text) == b""
        return
    with pytest.raises(ValueError):
        ra.decode_b64url(text)
