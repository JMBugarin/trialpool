"""Error taxonomy.

Two kinds of failure must never be confused in an evaluation:

* A **model failure** is the outcome of the command or file operation the
  model asked for: a non-zero exit, a timeout, a missing file. These follow
  Inspect's contract (``ExecResult`` or the documented exception types).
* An **infrastructure failure** is the provider failing to give the sample a
  working sandbox: a claim that never binds, a pool miss in strict mode, a
  broken exec stream, a pod that disappeared. These raise ``InfraError``
  subclasses, are recorded with ``infra_error=true`` on the sample's spans,
  and are never presented to the model as command output.
"""

from __future__ import annotations

from typing import Literal

from inspect_ai.util import SandboxUnavailableError

Phase = Literal["claim", "bind", "inject", "exec", "cleanup"]


class TrialpoolError(Exception):
    """Base class for errors raised by trialpool."""


class InfraError(TrialpoolError):
    """The provider could not give the sample a working sandbox."""

    def __init__(self, message: str, *, phase: Phase, retryable: bool = True) -> None:
        super().__init__(message)
        self.phase: Phase = phase
        self.retryable = retryable


class PoolMissError(InfraError):
    """A claim was not served from the warm pool and ``pool_miss`` is ``error``."""

    def __init__(self, message: str) -> None:
        super().__init__(message, phase="claim", retryable=True)


class TransportError(InfraError, SandboxUnavailableError):
    """The exec or file transport failed before the command produced a result.

    It also subclasses Inspect's ``SandboxUnavailableError``, so a tool call
    reports a ``sandbox_unavailable`` tool error instead of command output.
    """

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message, phase="exec", retryable=retryable)
