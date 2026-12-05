"""Error taxonomy.

Two kinds of failure must never be confused in an evaluation:

* A **model failure** is the outcome of the command or file operation the
  model asked for: a non-zero exit, a command timeout, a missing file. These
  follow Inspect's contract (``ExecResult`` or the documented exception
  types).
* An **infrastructure failure** is the provider failing to give the sample a
  working sandbox: a claim that never binds, a pool miss in strict mode, a
  lost session, a pod that disappeared. These raise ``InfraError``
  subclasses, carry a phase and a kind, are recorded with
  ``infra_error=true`` in the sample's outcome, and are never presented to
  the model as command output.

A ``ConfigurationError`` is neither: the run is set up wrong and retrying
cannot help.

``retryable`` says whether Trialpool itself may repeat the failed step. It is
true only when the step is known not to have taken effect (DESIGN.md,
section 13). Inspect's own sample retries are separate.
"""

from __future__ import annotations

from typing import Literal

from inspect_ai.util import SandboxUnavailableError

Phase = Literal["claim", "bind", "probe", "inject", "exec", "file", "cleanup"]


class TrialpoolError(Exception):
    """Base class for errors raised by trialpool."""


class ConfigurationError(TrialpoolError):
    """The configuration, templates or cluster setup cannot work as given."""


class InfraError(TrialpoolError):
    """The provider could not give the sample a working sandbox."""

    def __init__(self, message: str, *, phase: Phase, kind: str, retryable: bool = False) -> None:
        super().__init__(message)
        self.phase: Phase = phase
        self.kind = kind
        self.retryable = retryable


class PoolMissError(InfraError):
    """A claim was not served warm and ``pool_miss`` is ``error``.

    The claim has been deleted by the time this is raised.
    """

    def __init__(self, message: str, *, reason: str) -> None:
        super().__init__(message, phase="bind", kind="pool_miss")
        self.reason = reason


class TransportError(InfraError, SandboxUnavailableError):
    """A launcher session failed, so the operation has no result.

    It also subclasses Inspect's ``SandboxUnavailableError``, so a tool call
    reports a ``sandbox_unavailable`` tool error instead of command output.
    """

    def __init__(
        self,
        message: str,
        *,
        phase: Phase = "exec",
        kind: str = "session_lost",
        retryable: bool = False,
    ) -> None:
        super().__init__(message, phase=phase, kind=kind, retryable=retryable)
