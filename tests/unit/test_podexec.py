"""Pod-exec transport against a local exec endpoint (DESIGN.md, section 9).

The endpoint speaks the Kubernetes exec websocket protocols: one channel byte
per message, channel 3 carrying a ``metav1.Status``, and in v5 a ``[255, 0]``
message that closes stdin. Bridged to the scripted launcher of
``test_core``, it also runs whole operations through the session core.
"""

from __future__ import annotations

import asyncio
import json
import ssl
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any, ClassVar

import aiohttp
import anyio
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from tests.unit import launcher_fake as tc
from trialpool.errors import ConfigurationError
from trialpool.kube import KubeAccess
from trialpool.transport import podexec
from trialpool.transport.base import LauncherProcess, Transport, TransportStartError
from trialpool.transport.podexec import (
    BUFFER_BYTES,
    MAX_MESSAGE_BYTES,
    PROTOCOLS,
    STATUS_BYTES,
    ExecStreamError,
    PodExecTransport,
    exit_status,
)

LAUNCHER = "/.trialpool/launcher"
SUCCESS = json.dumps({"metadata": {}, "status": "Success"}).encode()


def failure(reason: str, causes: Any = None, message: str = "failed") -> bytes:
    status: dict[str, Any] = {
        "metadata": {},
        "status": "Failure",
        "message": message,
        "reason": reason,
    }
    if causes is not None:
        status["details"] = {"causes": causes}
    return json.dumps(status).encode()


def nonzero(code: str) -> bytes:
    return failure("NonZeroExitCode", [{"reason": "ExitCode", "message": code}])


ServerScript = Callable[[web.WebSocketResponse], Awaitable[None]]


async def echo(ws: web.WebSocketResponse) -> None:
    """Echo stdin to stdout and a note to stderr; status after the half-close."""
    for channel in (1, 2, 3):
        await ws.send_bytes(bytes((channel,)))  # channel announcements
    async for msg in ws:
        if msg.type is not aiohttp.WSMsgType.BINARY:
            return
        if msg.data == b"\xff\x00":
            await ws.send_bytes(b"\x03" + SUCCESS)
            return
        assert msg.data[0] == 0
        await ws.send_bytes(b"\x01" + msg.data[1:])
        await ws.send_bytes(b"\x02" + b"got " + str(len(msg.data) - 1).encode())


class ExecServer:
    def __init__(self) -> None:
        self.protocols: tuple[str, ...] = PROTOCOLS
        self.refuse: list[int] = []
        self.accept: str | None = "Bearer secret"
        self.script: ServerScript = echo
        self.requests: list[web.Request] = []
        self.on_request: Callable[[], object] | None = None
        self.errors: list[BaseException] = []
        self.done = asyncio.Event()
        self.autoping = True
        self.port = 0

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.requests.append(request)
        if self.on_request is not None:
            self.on_request()
        if self.refuse:
            return web.Response(status=self.refuse.pop(0), text="refused")
        if self.accept is not None and request.headers.get("Authorization") != self.accept:
            return web.Response(status=401, text="Unauthorized")
        ws = web.WebSocketResponse(protocols=self.protocols, autoping=self.autoping)
        await ws.prepare(request)
        try:
            await self.script(ws)
        except Exception as exc:
            self.errors.append(exc)
        finally:
            await ws.close()
            self.done.set()
        return ws


@pytest.fixture
async def server() -> AsyncIterator[ExecServer]:
    fake = ExecServer()
    app = web.Application()
    app.router.add_get("/api/v1/namespaces/{ns}/pods/{pod}/exec", fake.handle)
    test_server = TestServer(app, host="127.0.0.1")
    await test_server.start_server()
    assert test_server.port is not None
    fake.port = test_server.port
    yield fake
    await test_server.close()
    assert not fake.errors, fake.errors


def write_kubeconfig(
    path: Path, server: str, user: dict[str, Any], cluster: dict[str, Any] | None = None
) -> str:
    config = {
        "apiVersion": "v1",
        "kind": "Config",
        "current-context": "fake",
        "clusters": [{"name": "fake", "cluster": {"server": server, **(cluster or {})}}],
        "contexts": [{"name": "fake", "context": {"cluster": "fake", "user": "u"}}],
        "users": [{"name": "u", "user": user}],
    }
    path.write_text(json.dumps(config))  # JSON is YAML
    return str(path)


class Kube:
    """Creates transports for a kubeconfig and closes their sessions."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.opened: list[KubeAccess] = []

    async def transport(
        self,
        server: str,
        user: dict[str, Any] | None = None,
        cluster: dict[str, Any] | None = None,
    ) -> PodExecTransport:
        path = write_kubeconfig(
            self.tmp_path / "kubeconfig", server, user or {"token": "secret"}, cluster
        )
        kube = await KubeAccess.load(config_file=path)
        self.opened.append(kube)
        return PodExecTransport(
            kube, namespace="ns", pod="pod-1", container="task", launcher_path=LAUNCHER
        )


@pytest.fixture
async def kube(tmp_path: Path) -> AsyncIterator[Kube]:
    k = Kube(tmp_path)
    yield k
    for access in k.opened:
        await access.aclose()


async def open_session(kube: Kube, server: ExecServer, **user: Any) -> LauncherProcess:
    transport = await kube.transport(f"http://127.0.0.1:{server.port}", user or None)
    return await transport.start()


async def read_all(proc: LauncherProcess, *, stderr: bool = False) -> bytes:
    out = bytearray()
    while chunk := await (proc.receive_stderr() if stderr else proc.receive()):
        out += chunk
    return bytes(out)


# --- the request ----------------------------------------------------------------


async def test_request_carries_only_the_fixed_argv(kube: Kube, server: ExecServer) -> None:
    proc = await open_session(kube, server)
    await proc.send(b"hello")
    assert await proc.receive() == b"hello"
    assert await proc.receive_stderr() == b"got 5"
    await proc.close_input()
    assert await proc.receive() == b""
    assert await proc.wait() == 0
    await proc.abort()
    await proc.abort()  # idempotent

    (request,) = server.requests
    assert request.path == "/api/v1/namespaces/ns/pods/pod-1/exec"
    assert request.query.getall("command") == [LAUNCHER, "serve"]
    assert request.query.getall("container") == ["task"]
    assert {k: request.query[k] for k in ("stdin", "stdout", "stderr", "tty")} == {
        "stdin": "true",
        "stdout": "true",
        "stderr": "true",
        "tty": "false",
    }
    assert sorted(k for k, _ in request.query.items()) == sorted(
        ["command", "command", "container", "stdin", "stdout", "stderr", "tty"]
    )
    offered = request.headers["Sec-WebSocket-Protocol"].split(",")
    assert tuple(proto.strip() for proto in offered) == PROTOCOLS
    assert request.headers["Authorization"] == "Bearer secret"


async def test_server_path_prefix_is_kept(kube: Kube) -> None:
    transport = await kube.transport("https://example.test:6443/k8s/clusters/c-1/")
    assert str(transport.url).startswith(
        "wss://example.test:6443/k8s/clusters/c-1/api/v1/namespaces/ns/pods/pod-1/exec?"
    )


async def test_largest_fragment_is_one_message(kube: Kube, server: ExecServer) -> None:
    proc = await open_session(kube, server)
    size = Transport.max_fragment
    await proc.send(b"x" * size)
    got = bytearray()
    while len(got) < size:
        got += await proc.receive()
    assert got == b"x" * size
    assert await proc.receive_stderr() == f"got {size}".encode()
    with pytest.raises(ValueError, match="too large"):
        await proc.send(b"x" * (size + 1))
    await proc.abort()


# --- subprotocols and end of input --------------------------------------------------


async def test_v4_ends_input_by_closing_the_stream(kube: Kube, server: ExecServer) -> None:
    server.protocols = ("v4.channel.k8s.io",)
    proc = await open_session(kube, server)
    await proc.send(b"a")
    assert await proc.receive() == b"a"
    await proc.close_input()
    await asyncio.wait_for(server.done.wait(), 2)
    assert await proc.receive() == b""
    assert await proc.receive_stderr() == b"got 1"
    assert await proc.receive_stderr() == b""
    with pytest.raises(ExecStreamError, match="without a status"):
        await proc.wait()
    await proc.abort()


async def test_unoffered_subprotocol_is_refused_before_input(
    kube: Kube, server: ExecServer
) -> None:
    server.protocols = ("channel.k8s.io",)
    seen: list[bytes] = []

    async def record(ws: web.WebSocketResponse) -> None:
        async for msg in ws:
            seen.append(msg.data)

    server.script = record
    transport = await kube.transport(f"http://127.0.0.1:{server.port}")
    with pytest.raises(ExecStreamError, match="subprotocol None") as info:
        await transport.start()
    assert not isinstance(info.value, TransportStartError)
    await asyncio.wait_for(server.done.wait(), 2)
    assert seen == []


# --- output, status and faults -----------------------------------------------------


async def test_split_messages_and_announcements(kube: Kube, server: ExecServer) -> None:
    async def script(ws: web.WebSocketResponse) -> None:
        for channel in (1, 2, 3, 1, 2):
            await ws.send_bytes(bytes((channel,)))
        for byte in b"TPL/1 bytes":
            await ws.send_bytes(b"\x01" + bytes((byte,)))
        await ws.send_bytes(b"\x02diag")
        await ws.send_bytes(b"\x03" + SUCCESS[:7])
        await ws.send_bytes(b"\x03" + SUCCESS[7:])

    server.script = script
    proc = await open_session(kube, server)
    assert await read_all(proc) == b"TPL/1 bytes"
    assert await read_all(proc, stderr=True) == b"diag"
    assert await proc.wait() == 0
    await proc.abort()


@pytest.mark.parametrize(("status", "code"), [(nonzero("3"), 3), (nonzero("255"), 255)])
async def test_launcher_exit_status(
    kube: Kube, server: ExecServer, status: bytes, code: int
) -> None:
    async def script(ws: web.WebSocketResponse) -> None:
        await ws.send_bytes(b"\x01out")
        await ws.send_bytes(b"\x03" + status)

    server.script = script
    proc = await open_session(kube, server)
    assert await read_all(proc) == b"out"
    assert await proc.wait() == code
    await proc.abort()


def _sender(*messages: bytes | str) -> ServerScript:
    async def script(ws: web.WebSocketResponse) -> None:
        for m in messages:
            if isinstance(m, str):
                await ws.send_str(m)
            else:
                await ws.send_bytes(m)

    return script


@pytest.mark.parametrize(
    ("script", "match"),
    [
        (_sender(b"\x01out"), "without a status"),
        (_sender(b"\x01out", "1text"), "unexpected TEXT message"),
        (_sender(b"\x01out", b"\x04resize"), "unexpected exec channel 4"),
        (_sender(b"\x01out", b"\x00echo"), "unexpected exec channel 0"),
        (_sender(b"\x01out", b""), "empty message"),
        (_sender(b"\x01out", b"\x03" + SUCCESS + SUCCESS), "not JSON"),
        (_sender(b"\x01out", b"\x03" + b" " * (64 * 1024 + 1)), "too large"),
        (
            _sender(b"\x01out", b"\x03" + failure("InternalError", message="no such file")),
            "exec failed: InternalError: no such file",
        ),
    ],
    ids=["no-status", "text", "resize", "stdin", "empty", "two-statuses", "huge", "internal"],
)
async def test_stream_faults(
    kube: Kube, server: ExecServer, script: ServerScript, match: str
) -> None:
    server.script = script
    proc = await open_session(kube, server)
    assert await read_all(proc) == b"out"
    assert await read_all(proc, stderr=True) == b""
    with pytest.raises(ExecStreamError, match=match):
        await proc.wait()
    await proc.abort()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (SUCCESS, 0),
        (nonzero("1"), 1),
        (nonzero("2147483647"), 2147483647),
        (
            failure(
                "NonZeroExitCode",
                [{"reason": "Other", "message": "9"}, {"reason": "ExitCode", "message": "7"}],
            ),
            7,
        ),
        (nonzero("0"), "without a valid ExitCode"),
        (nonzero("07"), "without a valid ExitCode"),
        (nonzero("-1"), "without a valid ExitCode"),
        (nonzero("3 "), "without a valid ExitCode"),
        (nonzero("٣"), "without a valid ExitCode"),
        (nonzero("2147483648"), "without a valid ExitCode"),
        (failure("NonZeroExitCode"), "without a valid ExitCode"),
        (failure("NonZeroExitCode", {"reason": "ExitCode"}), "without a valid ExitCode"),
        (failure("NonZeroExitCode", [{"reason": "ExitCode", "message": 3}]), "without a valid"),
        (failure("Forbidden"), "exec failed: Forbidden"),
        (b'{"status": "Pending"}', "unknown exec status"),
        (b"[]", "not an object"),
        (b"\xff", "not JSON"),
        (b"", "without a status"),
    ],
)
def test_exit_status(raw: bytes, expected: int | str) -> None:
    if isinstance(expected, int):
        assert exit_status(raw) == expected
    else:
        with pytest.raises(ExecStreamError, match=expected):
            exit_status(raw)


# --- refusals, credentials and reachability ---------------------------------------


@pytest.mark.parametrize(
    ("refuse", "requests", "kind", "retryable"),
    [
        ([403], 1, "authorization", False),
        ([401, 401], 2, "authorization", False),
        ([404], 1, "binding", False),
        ([400], 1, "binding", False),
        ([405], 1, "connect", False),
        ([429], 1, "connect", True),
        ([500], 1, "connect", True),
        ([503], 1, "connect", True),
    ],
)
async def test_refused_upgrades_start_nothing(
    kube: Kube,
    server: ExecServer,
    refuse: list[int],
    requests: int,
    kind: str,
    retryable: bool,
) -> None:
    server.refuse = list(refuse)
    transport = await kube.transport(f"http://127.0.0.1:{server.port}")
    with pytest.raises(TransportStartError, match=f"HTTP {refuse[-1]}") as info:
        await transport.start()
    assert len(server.requests) == requests
    assert (info.value.kind, info.value.retryable) == (kind, retryable)


async def test_401_reloads_a_rotated_token_file(
    kube: Kube, server: ExecServer, tmp_path: Path
) -> None:
    token = tmp_path / "token"
    token.write_text("old")
    server.accept = "Bearer new"
    server.on_request = lambda: token.write_text("new")
    proc = await open_session(kube, server, tokenFile=str(token))
    await proc.abort()
    assert [r.headers["Authorization"] for r in server.requests] == ["Bearer old", "Bearer new"]


EXEC_PLUGIN = """
import json, sys
from pathlib import Path
counter = Path(sys.argv[1])
n = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(n))
print(json.dumps({
    "apiVersion": "client.authentication.k8s.io/v1",
    "kind": "ExecCredential",
    "status": {"token": f"t{n}", "expirationTimestamp": "2999-01-01T00:00:00Z"},
}))
"""


async def test_401_reruns_the_exec_plugin_once(
    kube: Kube, server: ExecServer, tmp_path: Path
) -> None:
    plugin = tmp_path / "plugin.py"
    plugin.write_text(EXEC_PLUGIN)
    counter = tmp_path / "runs"
    user = {
        "exec": {
            "apiVersion": "client.authentication.k8s.io/v1",
            "command": sys.executable,
            "args": ["-I", str(plugin), str(counter)],
            "interactiveMode": "Never",
        }
    }
    server.accept = "Bearer t2"
    transport = await kube.transport(f"http://127.0.0.1:{server.port}", user)
    for _ in range(2):
        proc = await transport.start()
        await proc.abort()
    # t1 was refused once; t2 is cached until it expires.
    assert [r.headers["Authorization"] for r in server.requests] == [
        "Bearer t1",
        "Bearer t2",
        "Bearer t2",
    ]
    assert counter.read_text() == "2"


FLAKY_PLUGIN = """
import json, sys
from pathlib import Path
counter = Path(sys.argv[1])
if counter.exists():
    raise SystemExit(3)
counter.write_text("1")
print(json.dumps({
    "apiVersion": "client.authentication.k8s.io/v1",
    "kind": "ExecCredential",
    "status": {"token": "t1", "expirationTimestamp": "2000-01-01T00:00:00Z"},
}))
"""


async def test_failing_exec_plugin_starts_nothing(kube: Kube, tmp_path: Path) -> None:
    plugin = tmp_path / "plugin.py"
    plugin.write_text(FLAKY_PLUGIN)
    user = {
        "exec": {
            "apiVersion": "client.authentication.k8s.io/v1",
            "command": sys.executable,
            "args": ["-I", str(plugin), str(tmp_path / "runs")],
        }
    }
    # The first credential has already expired, so the plugin runs again
    # before the upgrade, and fails.
    transport = await kube.transport("http://127.0.0.1:9", user)
    with pytest.raises(TransportStartError, match="credentials") as info:
        await transport.start()
    assert (info.value.kind, info.value.retryable) == ("connect", True)
    # A plugin that fails while the context is resolved is a setup error.
    with pytest.raises(ConfigurationError, match="exited with status 3"):
        await kube.transport("http://127.0.0.1:9", user)


async def test_unreachable_server_starts_nothing(kube: Kube) -> None:
    probe = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = probe.sockets[0].getsockname()[1]
    probe.close()
    await probe.wait_closed()
    transport = await kube.transport(f"http://127.0.0.1:{port}")
    with pytest.raises(TransportStartError, match="cannot reach") as info:
        await transport.start()
    assert (info.value.kind, info.value.retryable) == ("connect", True)


@pytest.mark.parametrize(
    "answer", [b"", b"garbage\r\n\r\n", b"HTTP/1.1 101"], ids=["closed", "not-http", "cut-off"]
)
async def test_no_status_after_the_request_leaves_the_start_unknown(
    kube: Kube, answer: bytes
) -> None:
    # The request went out: the server may have started the launcher.
    requests: list[bytes] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        requests.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(answer)
        await writer.drain()
        writer.close()

    raw = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        transport = await kube.transport(f"http://127.0.0.1:{raw.sockets[0].getsockname()[1]}")
        with pytest.raises(ExecStreamError, match="no answer"):
            await transport.start()
    finally:
        raw.close()
        await raw.wait_closed()
    assert len(requests) == 1


async def test_an_untrusted_server_certificate_is_terminal(kube: Kube) -> None:
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls = Path(__file__).parent / "data" / "tls"
    context.load_cert_chain(tls / "server.pem", tls / "server.key")
    reached: list[web.Request] = []

    async def handle(request: web.Request) -> web.StreamResponse:
        reached.append(request)
        return web.Response()

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    test_server = TestServer(app, host="127.0.0.1")
    await test_server.start_server(ssl=context)
    try:
        # No certificate-authority: the test CA is not trusted.
        transport = await kube.transport(f"https://127.0.0.1:{test_server.port}")
        with pytest.raises(TransportStartError, match="not trusted") as info:
            await transport.start()
    finally:
        await test_server.close()
    assert (info.value.kind, info.value.retryable) == ("connect", False)
    assert reached == []


MALFORMED_PLUGIN = """
import json, sys
from pathlib import Path
counter = Path(sys.argv[1])
first = not counter.exists() and sys.argv[2] == "first-ok"
counter.write_text("1")
status = {"token": "t1", "expirationTimestamp": "2000-01-01T00:00:00Z"} if first else {}
print(json.dumps({
    "apiVersion": "client.authentication.k8s.io/v1",
    "kind": "ExecCredential",
    "status": status,
}))
"""


def _malformed_plugin_user(tmp_path: Path, mode: str) -> dict[str, Any]:
    plugin = tmp_path / "malformed.py"
    plugin.write_text(MALFORMED_PLUGIN)
    return {
        "exec": {
            "apiVersion": "client.authentication.k8s.io/v1",
            "command": sys.executable,
            "args": ["-I", str(plugin), str(tmp_path / "malformed-runs"), mode],
            "interactiveMode": "Never",
        }
    }


async def test_unusable_exec_credential_never_reuses_the_old_one(
    kube: Kube, server: ExecServer, tmp_path: Path
) -> None:
    # The plugin's first credential has expired; its next answer exits 0
    # with neither a token nor a certificate. The old token must not be sent.
    server.accept = None
    user = _malformed_plugin_user(tmp_path, "first-ok")
    transport = await kube.transport(f"http://127.0.0.1:{server.port}", user)
    with pytest.raises(TransportStartError, match="neither a token") as info:
        await transport.start()
    assert (info.value.kind, info.value.retryable) == ("connect", True)
    assert server.requests == []


async def test_unusable_exec_credential_at_load_is_a_configuration_error(
    kube: Kube, tmp_path: Path
) -> None:
    user = _malformed_plugin_user(tmp_path, "never-ok")
    with pytest.raises(ConfigurationError, match="neither a token"):
        await kube.transport("http://127.0.0.1:9", user)


async def test_redirects_are_never_followed(kube: Kube) -> None:
    elsewhere: list[web.Request] = []

    async def other(request: web.Request) -> web.StreamResponse:
        elsewhere.append(request)
        return web.Response(text="elsewhere")

    target = TestServer(web.Application(), host="127.0.0.1")
    target.app.router.add_route("*", "/{tail:.*}", other)
    await target.start_server()

    async def redirect(request: web.Request) -> web.StreamResponse:
        raise web.HTTPFound(f"http://127.0.0.1:{target.port}{request.path_qs}")

    origin = TestServer(web.Application(), host="127.0.0.1")
    origin.app.router.add_route("*", "/{tail:.*}", redirect)
    await origin.start_server()
    try:
        transport = await kube.transport(f"http://127.0.0.1:{origin.port}")
        with pytest.raises(TransportStartError, match="HTTP 302") as info:
            await transport.start()
        assert (info.value.kind, info.value.retryable) == ("connect", False)
        assert elsewhere == []
    finally:
        await origin.close()
        await target.close()


class ConnectProxy:
    """Answers every CONNECT with a fixed status and records the request lines."""

    def __init__(self, status: int) -> None:
        self.status = status
        self.lines: list[bytes] = []
        self.port = 0
        self._server: asyncio.Server | None = None

    async def __aenter__(self) -> ConnectProxy:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            self.lines.append(await reader.readline())
            while (await reader.readline()) not in (b"\r\n", b""):
                pass
            writer.write(f"HTTP/1.1 {self.status} Refused\r\nContent-Length: 0\r\n\r\n".encode())
            await writer.drain()
            writer.close()

        self._server = await asyncio.start_server(handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()


@pytest.mark.parametrize(
    ("status", "retryable"), [(407, False), (403, False), (502, True), (503, True)]
)
async def test_proxy_tunnel_refusals_are_classified(
    kube: Kube, status: int, retryable: bool
) -> None:
    async with ConnectProxy(status) as proxy:
        transport = await kube.transport(
            "https://kube-api.test:6443", cluster={"proxy-url": f"http://127.0.0.1:{proxy.port}"}
        )
        with pytest.raises(TransportStartError, match=f"HTTP {status}") as info:
            await transport.start()
    assert (info.value.kind, info.value.retryable) == ("connect", retryable)
    assert proxy.lines == [b"CONNECT kube-api.test:6443 HTTP/1.1\r\n"]


_PROXY_ENV = ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy")


@pytest.fixture
def clean_proxy_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in _PROXY_ENV:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


async def test_environment_proxy_carries_an_https_upgrade(
    kube: Kube, clean_proxy_env: pytest.MonkeyPatch
) -> None:
    async with ConnectProxy(503) as proxy:
        clean_proxy_env.setenv("https_proxy", f"127.0.0.1:{proxy.port}")
        transport = await kube.transport("https://kube-api.test:6443")
        with pytest.raises(TransportStartError, match="HTTP 503"):
            await transport.start()
    assert proxy.lines == [b"CONNECT kube-api.test:6443 HTTP/1.1\r\n"]


@pytest.mark.parametrize(
    "cluster", [{"proxy-url": "https://127.0.0.1:3128"}, {"proxy-url": "socks5://127.0.0.1:1080"}]
)
async def test_only_plain_http_proxies_are_accepted(kube: Kube, cluster: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError, match="only http:// proxies"):
        await kube.transport("https://kube-api.test:6443", cluster=cluster)


async def test_tls_proxy_from_the_environment_is_refused(
    kube: Kube, clean_proxy_env: pytest.MonkeyPatch
) -> None:
    clean_proxy_env.setenv("HTTPS_PROXY", "https://proxy.test:3128")
    with pytest.raises(ConfigurationError, match="proxy environment"):
        await kube.transport("https://kube-api.test:6443")


# --- flow control, keepalive and teardown ----------------------------------------


class FakeWs:
    """Hands queued messages to the reader and keeps none once handed out."""

    def __init__(self) -> None:
        self.inbox: asyncio.Queue[aiohttp.WSMessage] = asyncio.Queue()
        self.closed = False

    async def receive(self) -> aiohttp.WSMessage:
        return await self.inbox.get()

    async def close(self) -> bool:
        self.closed = True
        return True

    async def send_bytes(self, data: bytes) -> None:
        pass


def binary(data: bytes) -> aiohttp.WSMessage:
    return aiohttp.WSMessage(aiohttp.WSMsgType.BINARY, data, None)


class Tracked(bytes):
    """A message that reports when its payload is copied and when it is freed."""

    log: ClassVar[list[str]] = []

    def __getitem__(self, index: Any) -> Any:
        if isinstance(index, slice):
            Tracked.log.append("copied")
        return super().__getitem__(index)

    def __del__(self) -> None:
        Tracked.log.append("freed")


async def _until(condition: Callable[[], bool]) -> None:
    for _ in range(500):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


async def test_a_waiting_message_is_held_once() -> None:
    Tracked.log.clear()
    ws = FakeWs()
    proc = podexec._PodExecProcess(ws, "v5.channel.k8s.io")  # type: ignore[arg-type]
    ws.inbox.put_nowait(binary(b"\x01" + b"a" * BUFFER_BYTES))
    await _until(lambda: proc._buffered == BUFFER_BYTES)
    ws.inbox.put_nowait(binary(Tracked(b"\x01" + b"b" * 1000)))
    await _until(lambda: not proc._space.is_set())  # the reader waits for room
    assert Tracked.log == []  # the payload is not copied while it waits
    assert await proc.receive() == b"a" * BUFFER_BYTES
    await _until(lambda: proc._buffered == 1000)
    # Copied into the queue, then the message itself is released before the
    # reader waits for the next one.
    assert Tracked.log == ["copied", "freed"]
    assert await proc.receive() == b"b" * 1000
    await proc.abort()


async def test_the_status_is_bounded_before_it_is_kept() -> None:
    ws = FakeWs()
    proc = podexec._PodExecProcess(ws, "v5.channel.k8s.io")  # type: ignore[arg-type]
    ws.inbox.put_nowait(binary(b"\x03" + b"x" * (STATUS_BYTES - 10)))
    ws.inbox.put_nowait(binary(b"\x03" + b"y" * 20))
    with pytest.raises(ExecStreamError, match="status is too large"):
        await proc.wait()
    assert len(proc._status) == STATUS_BYTES - 10
    await proc.abort()


async def test_output_buffering_is_bounded(
    kube: Kube, server: ExecServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(podexec, "BUFFER_BYTES", 256 * 1024)
    chunk = 64 * 1024
    total = 8 * 1024 * 1024

    async def script(ws: web.WebSocketResponse) -> None:
        for i in range(total // chunk):
            await ws.send_bytes(b"\x01" + bytes((i % 251,)) * chunk)
        await ws.send_bytes(b"\x03" + SUCCESS)

    server.script = script
    proc = await open_session(kube, server)
    got = bytearray()
    peak = 0
    while data := await proc.receive():
        peak = max(peak, proc._buffered)  # type: ignore[attr-defined]
        got += data
        if len(got) % (16 * chunk) == 0:
            await asyncio.sleep(0.01)
    assert len(got) == total
    assert all(got[i * chunk] == i % 251 for i in range(total // chunk))
    assert peak <= 256 * 1024
    assert await proc.wait() == 0
    await proc.abort()
    assert BUFFER_BYTES == 4 * 1024 * 1024


async def test_largest_messages_stay_within_the_bound(kube: Kube, server: ExecServer) -> None:
    # Messages just under the limit (aiohttp refuses a frame of exactly
    # max_msg_size bytes): each one fills the queue, and the next waits
    # unread until it drains.
    big = MAX_MESSAGE_BYTES - 2
    sent = asyncio.Event()

    async def script(ws: web.WebSocketResponse) -> None:
        for i in range(3):
            await ws.send_bytes(b"\x01" + bytes((i,)) * big)
        await ws.send_bytes(b"\x03" + SUCCESS)
        sent.set()

    server.script = script
    proc = await open_session(kube, server)
    await asyncio.sleep(0.5)
    assert proc._buffered == big  # type: ignore[attr-defined]
    got = bytearray()
    while data := await proc.receive():
        assert proc._buffered <= BUFFER_BYTES  # type: ignore[attr-defined]
        got += data
    assert [got[i * big] for i in range(3)] == [0, 1, 2]
    assert len(got) == 3 * big
    assert await proc.wait() == 0
    await proc.abort()


async def test_oversized_message_is_a_stream_fault(kube: Kube, server: ExecServer) -> None:
    async def script(ws: web.WebSocketResponse) -> None:
        await ws.send_bytes(b"\x01" + b"x" * MAX_MESSAGE_BYTES)

    server.script = script
    proc = await open_session(kube, server)
    assert await read_all(proc) == b""
    with pytest.raises(ExecStreamError):
        await proc.wait()
    await proc.abort()


async def test_silent_session_survives_with_keepalive(
    kube: Kube, server: ExecServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(podexec, "HEARTBEAT_S", 0.5)

    async def script(ws: web.WebSocketResponse) -> None:
        async def drain() -> None:
            async for _ in ws:
                pass

        task = asyncio.create_task(drain())
        await asyncio.sleep(2)
        await ws.send_bytes(b"\x01late")
        await ws.send_bytes(b"\x03" + SUCCESS)
        task.cancel()

    server.script = script
    proc = await open_session(kube, server)
    assert await read_all(proc) == b"late"
    assert await proc.wait() == 0
    await proc.abort()


async def test_unanswered_keepalive_ends_the_session(
    kube: Kube, server: ExecServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(podexec, "HEARTBEAT_S", 0.5)
    server.autoping = False

    async def script(ws: web.WebSocketResponse) -> None:
        await asyncio.sleep(3)  # reads nothing, so pings go unanswered

    server.script = script
    proc = await open_session(kube, server)
    start = time.monotonic()
    assert await read_all(proc) == b""
    assert time.monotonic() - start < 2
    with pytest.raises(ExecStreamError):
        await proc.wait()
    await proc.abort()


@pytest.mark.parametrize("answers_close", [True, False])
async def test_abort_is_prompt(kube: Kube, server: ExecServer, answers_close: bool) -> None:
    async def script(ws: web.WebSocketResponse) -> None:
        if answers_close:
            async for _ in ws:
                pass
        else:
            await asyncio.sleep(5)

    server.script = script
    proc = await open_session(kube, server)
    start = time.monotonic()
    await proc.abort()
    assert time.monotonic() - start < podexec.CLOSE_S + 1
    assert await proc.receive() == b""
    assert await proc.receive_stderr() == b""
    with pytest.raises(ConnectionResetError):
        await proc.send(b"late")


# --- whole operations through the session core ----------------------------------


def bridge(script: tc.Script) -> ServerScript:
    """Run a scripted launcher behind the exec endpoint."""

    async def run(ws: web.WebSocketResponse) -> None:
        side = tc.Launcher()

        async def host_to_launcher() -> None:
            async for msg in ws:
                if msg.data == b"\xff\x00":
                    await side.h2l_send.aclose()
                    return
                assert msg.data[0] == 0
                await side.h2l_send.send(msg.data[1:])
            side.h2l_send.close()

        async def launcher_to_host() -> None:
            async for chunk in side.l2h_recv:
                await ws.send_bytes(b"\x01" + chunk)

        async with anyio.create_task_group() as tg:
            tg.start_soon(host_to_launcher)
            try:
                with anyio.CancelScope() as scope:
                    tg.start_soon(launcher_to_host)
                    await script(side)
                await side.exited.wait()
            except tc.HostEOF:
                return
            finally:
                scope.cancel()
            async for chunk in side.l2h_recv:
                await ws.send_bytes(b"\x01" + chunk)
            code = side.status
            await ws.send_bytes(b"\x03" + (SUCCESS if code == 0 else nonzero(str(code))))
            tg.cancel_scope.cancel()

    return run


async def test_core_round_trip_over_the_exec_stream(kube: Kube, server: ExecServer) -> None:
    server.script = bridge(tc.exec_script(b"hi\n", b"warn\n", 3, want_input=b"in"))
    transport = await kube.transport(f"http://127.0.0.1:{server.port}")
    core = tc.make_core(transport)
    r = await core.exec(["sh", "-c", "x"], input="in", user="nonroot")
    assert (r.success, r.returncode, r.stdout, r.stderr) == (False, 3, "hi\n", "warn\n")
    assert core.fenced is None
