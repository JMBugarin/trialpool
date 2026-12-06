"""The transport interface (DESIGN.md, section 3).

A transport runs the fixed argv ``[launcher_path, "serve"]`` in the task
container without a PTY and exposes the process as byte streams. It adds no
caller data to the argv, the launch environment or the request URL, and it
interprets none of the bytes: users, environment, working directory,
timeouts, process cleanup and file semantics live in the launcher and the
session core, so every transport behaves the same way.
"""

from __future__ import annotations

import abc


class TransportStartError(Exception):
    """The launcher process was not started, so nothing reached it.

    ``kind`` names the cause in the resulting ``TransportError``:
    ``connect`` by default, ``authorization`` when the cluster rejects the
    credentials after the transport's own refresh, or ``binding`` when the
    target no longer accepts sessions. ``retryable`` is false when a fresh
    attempt cannot help; the core then reports the failure without
    retrying (DESIGN.md, section 13). ``fence`` marks a target that is
    definitely not the bound one.
    """

    def __init__(
        self, message: str, *, kind: str = "connect", retryable: bool = True, fence: bool = False
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.retryable = retryable
        #: The target is definitely not the bound one: the core fences the
        #: environment, which retires it (DESIGN.md, 12.6).
        self.fence = fence


class BindingError(Exception):
    """The bound target no longer matches, or could not be checked (DESIGN.md, 12.6).

    ``fence`` is true for a definite mismatch: the environment must not run
    anything more and is retired. Otherwise the check could not complete,
    and ``retryable`` says whether trying again may help.
    """

    def __init__(
        self, message: str, *, kind: str = "binding", fence: bool = True, retryable: bool = False
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.fence = fence
        self.retryable = retryable


class LauncherProcess(abc.ABC):
    """One running ``launcher serve`` process."""

    @abc.abstractmethod
    async def send(self, data: bytes) -> None:
        """Write one fragment, at most ``Transport.max_fragment`` bytes, to stdin.

        The core bounds the time and never cancels a send part way: an
        interrupted send leaves the stream in an unknown state.
        """

    @abc.abstractmethod
    async def close_input(self) -> None:
        """Close the launcher's stdin."""

    @abc.abstractmethod
    async def receive(self) -> bytes:
        """Return the next stdout bytes, or ``b""`` at end of stream."""

    @abc.abstractmethod
    async def receive_stderr(self) -> bytes:
        """Return the next stderr bytes, or ``b""`` at end of stream."""

    @abc.abstractmethod
    async def wait(self) -> int | None:
        """Wait for the reported exit status.

        Return ``None`` if the transport has no exit status. If reading the
        status fails, let the read exception propagate. The core treats
        both cases as a lost acknowledgement after a valid RESULT.
        """

    @abc.abstractmethod
    async def abort(self) -> None:
        """Tear the session down. Idempotent; must not raise or block for long."""


class Transport(abc.ABC):
    """Starts launcher sessions in one task container."""

    #: Maximum encoded bytes per send, including frame heads. Must fit a full BIND.
    max_fragment: int = 256 * 1024 + 5

    @abc.abstractmethod
    async def start(self) -> LauncherProcess:
        """Start ``[launcher_path, "serve"]``.

        Raises ``TransportStartError`` when the process definitely did not
        start, and ``ConfigurationError`` when the configuration cannot
        work; the core passes the latter on unchanged. Any other exception
        leaves the start unknown. The core retries that as a transient
        ``connect`` failure, which is safe because nothing has been sent.
        """
