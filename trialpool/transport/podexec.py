"""Pod-exec transport (DESIGN.md, section 9).

Runs ``[launcher_path, "serve"]`` through the Kubernetes exec API over a
websocket that Trialpool opens itself, so the subprotocol is negotiated
explicitly and no client library merges or decodes frames (DESIGN.md, 2.3).
Every websocket message starts with a channel byte: 0 is the launcher's
stdin, 1 its stdout (TPL/1), 2 its stderr (diagnostics) and 3 a
``metav1.Status`` that reports how the launcher process ended.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re

import aiohttp

from trialpool.kube import CredentialError, Credentials, KubeAccess, RedirectRefused
from trialpool.transport.base import LauncherProcess, Transport, TransportStartError

PROTOCOLS = ("v5.channel.k8s.io", "v4.channel.k8s.io")
STDIN, STDOUT, STDERR, STATUS = 0, 1, 2, 3
_CLOSE_CHANNEL = 255  # v5: a message [255, channel] closes that channel.

#: Keepalive for silent sessions: a ping after this much quiet, and the
#: stream counts as lost if no pong follows within half of it.
HEARTBEAT_S = 30.0
#: How long ``abort`` waits for the closing handshake.
CLOSE_S = 1.0
#: Output queued ahead of the session core. A message that would take the
#: queue past this waits, unread from the socket, until the core catches up,
#: so at most one more message is held in memory while the queue is full;
#: its payload is copied only when it joins the queue.
BUFFER_BYTES = 4 * 1024 * 1024
#: The largest websocket message accepted.
MAX_MESSAGE_BYTES = 4 * 1024 * 1024
#: The status on channel 3 is kept apart from the output queue, up to this.
STATUS_BYTES = 64 * 1024

_EXIT_CODE = re.compile(r"[1-9][0-9]{0,9}")


class ExecStreamError(Exception):
    """The exec stream broke or reported a failure that is not a launcher exit."""


class PodExecTransport(Transport):
    """Starts launcher sessions in one container through the exec API."""

    def __init__(
        self,
        kube: KubeAccess,
        *,
        namespace: str,
        pod: str,
        container: str,
        launcher_path: str,
    ) -> None:
        self._kube = kube
        base = kube.server.with_scheme("wss" if kube.server.scheme == "https" else "ws")
        path = f"{base.path.rstrip('/')}/api/v1/namespaces/{namespace}/pods/{pod}/exec"
        self.url = base.with_path(path, encoded=False).with_query(
            [
                ("command", launcher_path),
                ("command", "serve"),
                ("container", container),
                ("stdin", "true"),
                ("stdout", "true"),
                ("stderr", "true"),
                ("tty", "false"),
            ]
        )

    async def start(self) -> LauncherProcess:
        ws = await self._upgrade()
        if ws.protocol not in PROTOCOLS:
            # Nothing has been sent, but the server accepted the upgrade, so
            # the launcher may be running; it ends at its BIND deadline.
            with contextlib.suppress(Exception):
                await asyncio.wait_for(ws.close(), CLOSE_S)
            raise ExecStreamError(f"the exec stream selected subprotocol {ws.protocol!r}")
        return _PodExecProcess(ws, ws.protocol)

    async def _upgrade(self) -> aiohttp.ClientWebSocketResponse:
        kube = self._kube
        credentials: Credentials | None = None
        for attempt in (1, 2):
            try:
                # The second attempt follows a 401 and gets the replacement.
                credentials = await kube.credentials(refused=credentials)
            except CredentialError as exc:
                raise TransportStartError(f"cannot load cluster credentials: {exc}") from exc
            headers = {}
            if credentials.authorization is not None:
                headers["Authorization"] = credentials.authorization
            try:
                return await kube.http.ws_connect(
                    self.url,
                    protocols=PROTOCOLS,
                    headers=headers,
                    ssl=credentials.ssl,
                    server_hostname=kube.tls_server_name,
                    proxy=kube.proxy,
                    heartbeat=HEARTBEAT_S,
                    timeout=aiohttp.ClientWSTimeout(ws_receive=None, ws_close=CLOSE_S),
                    autoclose=True,
                    autoping=True,
                    max_msg_size=MAX_MESSAGE_BYTES,
                )
            except aiohttp.WSServerHandshakeError as exc:
                if exc.status == 101:
                    # The server switched protocols, so the launcher may run.
                    raise ExecStreamError(f"exec upgrade failed: {exc.message}") from exc
                if exc.status == 401 and attempt == 1:
                    continue
                raise refusal(exc.status, exc.message) from exc
            except RedirectRefused as exc:
                # Redirects are never followed, so nothing else was asked.
                raise refusal(exc.status, f"redirect to {exc.location!r}") from exc
            except aiohttp.ClientHttpProxyError as exc:
                raise proxy_refusal(exc.status, exc.message) from exc
            except aiohttp.ClientConnectorCertificateError as exc:
                # The server's certificate failed verification: nothing was
                # sent, and repeating meets the same certificate.
                raise TransportStartError(
                    f"the API server's certificate is not trusted: {exc}", retryable=False
                ) from exc
            except aiohttp.ClientConnectorError as exc:
                # No request reached the API server.
                raise TransportStartError(f"cannot reach the API server: {exc}") from exc
            except (aiohttp.ClientError, OSError) as exc:
                # The request was sent and no HTTP status came back (the
                # connection ended, or the answer was not HTTP): the server
                # may have started the launcher, which then ends at its BIND
                # deadline, so the start is unknown (section 13).
                raise ExecStreamError(
                    f"the exec upgrade got no answer: {type(exc).__name__}: {exc}"
                ) from exc
        raise AssertionError("unreachable")


def proxy_refusal(status: int, message: str) -> TransportStartError:
    """Classify a proxy's answer to CONNECT: the API server was never reached.

    A refused tunnel (407 proxy authentication, 403 and the like) stays
    refused for the same proxy settings, so it is terminal; a proxy that
    timed out, was rate limited or could not reach the server may succeed
    later.
    """
    text = f"the proxy refused the tunnel to the API server with HTTP {status}: {message}"
    retryable = status in (408, 429) or status >= 500
    return TransportStartError(text, kind="connect", retryable=retryable)


def refusal(status: int, message: str) -> TransportStartError:
    """Classify an exec upgrade the API server answered without switching (13).

    Nothing started, so every refusal is free of effects. Rejected
    credentials after the one refresh and denied access are terminal, as
    is a pod or container that can no longer run sessions. Rate limits and
    server errors may pass, so they stay retryable.
    """
    text = f"exec upgrade refused with HTTP {status}: {message}"
    if status in (401, 403):
        return TransportStartError(text, kind="authorization", retryable=False)
    if status in (400, 404, 410):
        return TransportStartError(text, kind="binding", retryable=False)
    if status in (408, 429) or status >= 500:
        return TransportStartError(text)
    return TransportStartError(text, retryable=False)


class _PodExecProcess(LauncherProcess):
    def __init__(self, ws: aiohttp.ClientWebSocketResponse, protocol: str) -> None:
        self._ws = ws
        self._half_close = protocol == "v5.channel.k8s.io"
        self._stdout: asyncio.Queue[bytes] = asyncio.Queue()
        self._stderr: asyncio.Queue[bytes] = asyncio.Queue()
        self._buffered = 0
        self._space = asyncio.Event()
        self._space.set()
        self._status = bytearray()
        self._fault: str | None = None
        self._reader = asyncio.create_task(self._read())

    # --- reading --------------------------------------------------------------

    async def _read(self) -> None:
        try:
            while self._fault is None:
                kind, data, _ = await self._ws.receive()
                if kind in (
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                ):
                    return
                if kind is aiohttp.WSMsgType.ERROR:
                    self._fault = f"exec stream failed: {data}"
                elif kind is not aiohttp.WSMsgType.BINARY:
                    self._fault = f"unexpected {kind.name} message on the exec stream"
                else:
                    await self._route(data)
                # Drop the message before waiting for the next one, so only
                # the queued copy of its payload stays in memory.
                del data
        except Exception as exc:
            self._fault = f"reading the exec stream failed: {type(exc).__name__}: {exc}"
        finally:
            self._stdout.put_nowait(b"")
            self._stderr.put_nowait(b"")

    async def _route(self, data: bytes) -> None:
        if not data:
            self._fault = "empty message on the exec stream"
            return
        channel, size = data[0], len(data) - 1
        if channel == STATUS:
            if len(self._status) + size > STATUS_BYTES:
                self._fault = "the exec status is too large"
                return
            self._status += memoryview(data)[1:]
            return
        if channel not in (STDOUT, STDERR):
            self._fault = f"message on unexpected exec channel {channel}"
            return
        if not size:
            return  # servers announce channels with empty messages
        while self._buffered and self._buffered + size > BUFFER_BYTES:
            self._space.clear()
            await self._space.wait()
        # The payload is copied only now: while the message waits, the
        # message itself is the one copy held.
        (self._stdout if channel == STDOUT else self._stderr).put_nowait(data[1:])
        self._buffered += size

    async def _next(self, queue: asyncio.Queue[bytes]) -> bytes:
        chunk = await queue.get()
        if not chunk:
            queue.put_nowait(b"")  # end of stream stays visible
            return b""
        self._buffered -= len(chunk)
        self._space.set()
        return chunk

    async def receive(self) -> bytes:
        return await self._next(self._stdout)

    async def receive_stderr(self) -> bytes:
        return await self._next(self._stderr)

    async def wait(self) -> int | None:
        await asyncio.wait({self._reader})
        if self._fault is not None:
            raise ExecStreamError(self._fault)
        return exit_status(bytes(self._status))

    # --- writing --------------------------------------------------------------

    async def send(self, data: bytes) -> None:
        if len(data) > PodExecTransport.max_fragment:
            raise ValueError(f"fragment of {len(data)} bytes is too large")
        await self._ws.send_bytes(bytes((STDIN,)) + data)

    async def close_input(self) -> None:
        if self._half_close:
            await self._ws.send_bytes(bytes((_CLOSE_CHANNEL, STDIN)))
        else:
            # v4 has no half-close, so ending the input ends the stream
            # (DESIGN.md, 5.5).
            await self.abort()

    async def abort(self) -> None:
        if not self._ws.closed:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._ws.close(), CLOSE_S)
        self._reader.cancel()
        await asyncio.wait({self._reader})
        self._space.set()


def exit_status(raw: bytes) -> int:
    """The launcher's exit status from the channel 3 ``metav1.Status``.

    ``Success`` is 0. A ``Failure`` with reason ``NonZeroExitCode`` carries
    the status in a cause with reason ``ExitCode`` and a decimal message. Any
    other status is a transport fault.
    """
    if not raw:
        raise ExecStreamError("the exec stream ended without a status")
    try:
        status = json.loads(raw)
    except ValueError as exc:
        raise ExecStreamError("the exec status is not JSON") from exc
    if not isinstance(status, dict):
        raise ExecStreamError("the exec status is not an object")
    outcome = status.get("status")
    if outcome == "Success":
        return 0
    if outcome != "Failure":
        raise ExecStreamError(f"unknown exec status {outcome!r}")
    reason = status.get("reason")
    if reason == "NonZeroExitCode":
        details = status.get("details")
        causes = details.get("causes") if isinstance(details, dict) else None
        for cause in causes if isinstance(causes, list) else ():
            if isinstance(cause, dict) and cause.get("reason") == "ExitCode":
                message = cause.get("message")
                if isinstance(message, str) and _EXIT_CODE.fullmatch(message):
                    code = int(message)
                    if code <= 0x7FFFFFFF:
                        return code
        raise ExecStreamError("NonZeroExitCode status without a valid ExitCode cause")
    raise ExecStreamError(f"exec failed: {reason}: {status.get('message')}")


__all__ = ["PROTOCOLS", "ExecStreamError", "PodExecTransport", "exit_status", "refusal"]
