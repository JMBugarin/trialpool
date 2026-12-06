"""Allocation identity, claim names, labels and annotations (DESIGN.md, 12.1, 12.2, 12.8)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
import uuid
from dataclasses import dataclass
from typing import Any

from trialpool.config import LABEL_DOMAIN

#: Attempt slots per allocation identity (12.2).
SLOTS = 8

LABEL_RUN = f"{LABEL_DOMAIN}/run-id"
LABEL_EVAL = f"{LABEL_DOMAIN}/eval-id"
LABEL_SAMPLE = f"{LABEL_DOMAIN}/sample"
LABEL_EPOCH = f"{LABEL_DOMAIN}/epoch"
LABEL_ENVIRONMENT = f"{LABEL_DOMAIN}/environment"

#: Raw values, on claims, pods (through additionalPodMetadata) and Leases.
ANN_RUN = f"{LABEL_DOMAIN}/run"
ANN_EVAL = f"{LABEL_DOMAIN}/eval"
ANN_SAMPLE = f"{LABEL_DOMAIN}/sample"
ANN_TASK = f"{LABEL_DOMAIN}/task"
#: The canonical identity (12.1), on claims and Leases.
ANN_IDENTITY = f"{LABEL_DOMAIN}/identity"
#: The attempt token (12.3), on claims and Leases.
ANN_ATTEMPT = f"{LABEL_DOMAIN}/attempt"
#: The resolved API server and namespace the allocation was made in.
ANN_SCOPE = f"{LABEL_DOMAIN}/scope"
#: Holder state on the Lease (12.5).
ANN_STATE = f"{LABEL_DOMAIN}/state"
#: Claim names the holder intended to create, comma-separated (12.3, 12.4).
ANN_INTENDED = f"{LABEL_DOMAIN}/intended"

#: The process run ID when Inspect supplies none (12.1).
_PROCESS_RUN_ID = os.environ.get("TRIALPOOL_RUN_ID") or f"trialpool-{uuid.uuid4().hex}"
#: The eval ID for calls made outside an active sample.
_PROCESS_EVAL_ID = f"trialpool-direct-{uuid.uuid4().hex}"


@dataclass(frozen=True)
class Identity:
    """The canonical identity of one environment allocation (12.1)."""

    run_id: str
    eval_id: str
    sample_id: int | str
    epoch: int
    environment: str

    def __post_init__(self) -> None:
        if isinstance(self.sample_id, bool) or not isinstance(self.sample_id, int | str):
            raise TypeError("sample_id must be an int or a str")
        if isinstance(self.epoch, bool) or not isinstance(self.epoch, int) or self.epoch < 1:
            raise ValueError("epoch must be a positive int")
        for value in (self.run_id, self.eval_id, self.environment):
            if not value:
                raise ValueError("run, eval and environment IDs must be non-empty")
        self.canonical()  # rejects text that is not valid UTF-8 (lone surrogates)

    @property
    def typed_sample(self) -> list[Any]:
        return ["int" if isinstance(self.sample_id, int) else "str", self.sample_id]

    def canonical(self) -> bytes:
        """Compact UTF-8 JSON ``[run_id, eval_id, [type, id], epoch, environment]``."""
        value = [self.run_id, self.eval_id, self.typed_sample, self.epoch, self.environment]
        return _compact(value)

    @classmethod
    def parse(cls, raw: str) -> Identity:
        """Read an identity back from its canonical form, exactly."""
        value = json.loads(raw)
        if not (isinstance(value, list) and len(value) == 5 and isinstance(value[2], list)):
            raise ValueError("not a Trialpool identity")
        run_id, eval_id, (kind, sample_id), epoch, environment = value
        if kind not in ("int", "str") or (kind == "int") != isinstance(sample_id, int):
            raise ValueError("not a Trialpool identity")
        if not all(isinstance(v, str) for v in (run_id, eval_id, environment)):
            raise ValueError("not a Trialpool identity")
        identity = cls(run_id, eval_id, sample_id, epoch, environment)
        if identity.canonical().decode() != raw:
            raise ValueError("identity is not in canonical form")
        return identity

    def claim_name(self, slot: int) -> str:
        """``tp-<16 lowercase base32 characters of sha256(identity)>-<slot>`` (12.2)."""
        if not 0 <= slot < SLOTS:
            raise ValueError(f"slot must be in 0..{SLOTS - 1}")
        digest = hashlib.sha256(self.canonical()).digest()
        return f"tp-{base64.b32encode(digest).decode().lower()[:16]}-{slot}"

    def labels(self) -> dict[str, str]:
        """Claim and pod labels (12.8): hashed IDs, the epoch and the environment."""
        return {
            LABEL_RUN: _h16(self.run_id.encode()),
            LABEL_EVAL: _h16(self.eval_id.encode()),
            LABEL_SAMPLE: _h16(_compact(self.typed_sample)),
            LABEL_EPOCH: str(self.epoch),
            LABEL_ENVIRONMENT: self.environment,
        }

    def pod_annotations(self, task: str) -> dict[str, str]:
        """Raw values for the claim and, through additionalPodMetadata, the pod (12.8)."""
        return {
            ANN_RUN: self.run_id,
            ANN_EVAL: self.eval_id,
            ANN_SAMPLE: _compact(self.typed_sample).decode(),
            ANN_TASK: task,
        }


def run_label(run_id: str) -> str:
    """The hashed run label value GC uses as a prefilter (12.7)."""
    return _h16(run_id.encode())


def resolve(environment: str, *, call_id: str | None = None) -> Identity:
    """The identity for ``environment`` in the current context (12.1).

    Inside an Inspect sample the active run, eval, sample and epoch are used;
    a run without its own ID uses ``TRIALPOOL_RUN_ID`` or a stable random
    process run ID. Outside a sample, ``call_id`` (shared by one call's
    environments) stands in for the sample ID, with a process-scoped eval ID
    and epoch 1.
    """
    from inspect_ai.log._samples import sample_active

    active = sample_active()
    if active is not None and active.sample.id is not None:
        return Identity(
            run_id=active.run_id or _PROCESS_RUN_ID,
            eval_id=active.eval_id,
            sample_id=active.sample.id,
            epoch=active.epoch,
            environment=environment,
        )
    return Identity(
        run_id=(active.run_id if active is not None else None) or _PROCESS_RUN_ID,
        eval_id=_PROCESS_EVAL_ID,
        sample_id=call_id or new_call_id(),
        epoch=1,
        environment=environment,
    )


def new_call_id() -> str:
    """A fresh sample ID for an allocation made outside an Inspect sample."""
    return f"call-{uuid.uuid4().hex}"


def attempt_token() -> str:
    """128 random bits as 32 lowercase hex characters (12.3)."""
    return secrets.token_hex(16)


def process_run_id() -> str:
    return _PROCESS_RUN_ID


def _compact(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


def _h16(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]
