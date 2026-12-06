"""A transport that checks its binding before every session (DESIGN.md, 12.6).

Every operation, including a reconnect, verifies the stored owner chain and
holder Lease against the API immediately before the transport opens. A
definite mismatch fences the environment before anything reaches the
container; a check that could not complete is a start failure that the core
retries only when the check says it may.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from trialpool.transport.base import BindingError, LauncherProcess, Transport, TransportStartError

Verify = Callable[[], Awaitable[None]]


class BoundTransport(Transport):
    """Wraps the transport of one bound environment."""

    def __init__(self, inner: Transport, verify: Verify) -> None:
        self.inner = inner
        self._verify = verify
        self.max_fragment = inner.max_fragment

    async def start(self) -> LauncherProcess:
        try:
            await self._verify()
        except BindingError as exc:
            raise TransportStartError(
                f"binding check before opening the session failed: {exc}",
                kind=exc.kind,
                retryable=exc.retryable,
                fence=exc.fence,
            ) from exc
        return await self.inner.start()
