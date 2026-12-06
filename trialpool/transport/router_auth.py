"""Credentials for the sandbox-router transport (DESIGN.md, 10.1 and 10.2).

Two independent credentials travel with every RPC:

* ``x-sandboxd-token``: the per-Pod sandboxd token. The driver and a trusted
  init container share a deployment seed of 32 random bytes and each derive
  ``base64url(HMAC-SHA256(seed, "trialpool/sandboxd/v1" || 0x00 || Pod UID
  || 0x00 || container))``, unpadded. The Pod holds only the token's SHA-256
  digest. ``tests/vectors/sandboxd_token.json`` is shared with the launcher.
* ``authorization: Bearer v2.<kid>.<payload>.<signature>``: a scoped token
  the router verifies and strips. It binds one RPC path of one Sandbox UID
  and port for 60 seconds, signed with Ed25519 over
  ``agent-sandbox/scoped-token/v2.<kid>.<payload>`` as the pinned router's
  ``authz.MintScopedTokenV2`` does.

Neither value is logged, put in an error message, a URL or a launcher header.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
import re
import time

from trialpool.errors import ConfigurationError

SEED_LEN = 32
SANDBOXD_TOKEN_CONTEXT = b"trialpool/sandboxd/v1"
SCOPED_V2_CONTEXT = "agent-sandbox/scoped-token/v2."
#: Lifetime of a scoped token; minted per call (10.2).
SCOPED_TTL_S = 60
#: The router accepts no method but POST for gRPC.
GRPC_METHOD = "POST"

_B64URL = re.compile(r"[A-Za-z0-9_-]*")
_KEY_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def b64url(data: bytes) -> str:
    """Unpadded base64url."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def decode_b64url(text: str) -> bytes:
    """Strict unpadded base64url: the alphabet only, and the canonical encoding."""
    if not _B64URL.fullmatch(text) or len(text) % 4 == 1:
        raise ValueError("not unpadded base64url")
    try:
        raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except binascii.Error as exc:
        raise ValueError("not unpadded base64url") from exc
    if b64url(raw) != text:
        # Nonzero bits after the last byte: not the encoding of any value.
        raise ValueError("not the canonical unpadded base64url encoding")
    return raw


def _decode_key(text: str, what: str) -> bytes:
    text = text.removesuffix("\n")
    try:
        raw = decode_b64url(text)
    except ValueError:
        raise ConfigurationError(f"the {what} is not unpadded base64url") from None
    if len(raw) != SEED_LEN:
        raise ConfigurationError(f"the {what} must decode to {SEED_LEN} bytes, not {len(raw)}")
    return raw


def decode_seed(text: str) -> bytes:
    """The sandboxd deployment seed; one trailing newline is accepted."""
    return _decode_key(text, "sandboxd seed")


def sandboxd_token(seed: bytes, pod_uid: str, container: str) -> str:
    """The token sandboxd in ``container`` of the Pod ``pod_uid`` accepts."""
    if len(seed) != SEED_LEN:
        raise ValueError("the sandboxd seed must be 32 bytes")
    message = b"\0".join((SANDBOXD_TOKEN_CONTEXT, pod_uid.encode(), container.encode()))
    return b64url(hmac.new(seed, message, hashlib.sha256).digest())


def sandboxd_digest(token: str) -> str:
    """The lowercase hexadecimal SHA-256 that ``--auth-token-sha256`` takes."""
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def read_env_key(name: str, what: str) -> bytes:
    """A 32-byte key from environment variable ``name`` (never echoed)."""
    value = os.environ.get(name)
    if not value:
        raise ConfigurationError(f"environment variable {name} with the {what} is not set")
    return _decode_key(value, what)


class ScopedTokenSigner:
    """Mints scoped v2 router tokens with one Ed25519 key (10.2)."""

    def __init__(self, seed: bytes, key_id: str) -> None:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

        if not _KEY_ID.fullmatch(key_id):
            raise ConfigurationError(f"router signing key ID {key_id!r} is not valid")
        if len(seed) != SEED_LEN:
            raise ConfigurationError("the router signing key must be a 32-byte Ed25519 seed")
        self._key = Ed25519PrivateKey.from_private_bytes(seed)
        self.key_id = key_id
        self.public_key = b64url(
            self._key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        )

    @classmethod
    def from_env(cls, name: str, key_id: str) -> ScopedTokenSigner:
        return cls(read_env_key(name, "router signing key"), key_id)

    def mint(
        self,
        *,
        namespace: str,
        name: str,
        uid: str,
        port: int,
        path: str,
        now: float | None = None,
        ttl_s: int = SCOPED_TTL_S,
    ) -> str:
        """A token for one RPC ``path`` of one Sandbox UID and port."""
        if not (namespace and name and uid) or not 1 <= port <= 65535:
            raise ValueError("a scoped token needs a namespace, name, UID and port")
        if not path.startswith("/") or ttl_s < 1:
            raise ValueError("a scoped token needs an absolute path and a positive lifetime")
        expires = int(time.time() if now is None else now) + ttl_s
        # The field order and compact form of the router's own encoding.
        claims = {
            "ns": namespace,
            "name": name,
            "uid": uid,
            "port": port,
            "method": GRPC_METHOD,
            "path": path,
            "exp": expires,
        }
        payload = b64url(json.dumps(claims, separators=(",", ":")).encode("ascii"))
        signature = self._key.sign(f"{SCOPED_V2_CONTEXT}{self.key_id}.{payload}".encode("ascii"))
        return f"v2.{self.key_id}.{payload}.{b64url(signature)}"
