"""Credentials and proxy rules of one kubeconfig context (DESIGN.md, section 9).

An HTTPS endpoint with the fixtures in ``data/tls`` records the bearer and
the client certificate of every request, so each test sees exactly which
credential went out. A scripted exec plugin answers from a plan file, one
entry per run, and logs how it was started.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import os
import ssl
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from trialpool import kube as kube_module
from trialpool.errors import ConfigurationError
from trialpool.kube import CredentialError, KubeAccess, environment_proxy
from trialpool.kubeapi import ApiUnavailable, KubeApi
from trialpool.transport.podexec import PROTOCOLS, PodExecTransport

TLS = Path(__file__).parent / "data" / "tls"
V1 = "client.authentication.k8s.io/v1"
FAR = "2999-01-01T00:00:00Z"
PAST = "2000-01-01T00:00:00Z"
VECTORS = json.loads((Path(__file__).parents[1] / "vectors" / "proxy_env.json").read_text())


def pem(name: str) -> str:
    return (TLS / name).read_text()


def token(value: str, expires: str | None = FAR) -> dict[str, Any]:
    status: dict[str, Any] = {"token": value}
    if expires is not None:
        status["expirationTimestamp"] = expires
    return {"status": status}


def cert(name: str, expires: str | None = FAR) -> dict[str, Any]:
    status: dict[str, Any] = {
        "clientCertificateData": pem(f"{name}.pem"),
        "clientKeyData": pem(f"{name}.key"),
    }
    if expires is not None:
        status["expirationTimestamp"] = expires
    return {"status": status}


# --- the endpoint and the plugin ------------------------------------------------


class Api:
    """Answers 200 to accepted credentials and 401 to the rest, like the API server."""

    def __init__(self) -> None:
        self.seen: list[tuple[str | None, str | None]] = []
        self.accept: set[tuple[str | None, str | None]] = set()
        self.url = ""

    async def handle(self, request: web.Request) -> web.StreamResponse:
        peer = request.transport.get_extra_info("peercert") if request.transport else None
        subject = dict(item[0] for item in peer["subject"]) if peer else {}
        who = (request.headers.get("Authorization"), subject.get("commonName"))
        self.seen.append(who)
        if who not in self.accept:
            return web.json_response({"kind": "Status", "reason": "Unauthorized"}, status=401)
        if request.path.endswith("/exec"):
            ws = web.WebSocketResponse(protocols=PROTOCOLS)
            await ws.prepare(request)
            async for _ in ws:
                pass
            return ws
        return web.json_response({"kind": "Pod", "metadata": {"name": "p"}})


@pytest.fixture
async def api() -> AsyncIterator[Api]:
    fake = Api()
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", fake.handle)
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=TLS / "ca.pem")
    context.load_cert_chain(TLS / "server.pem", TLS / "server.key")
    # Like the API server: a client certificate is optional, and one that
    # does not verify leaves the request unauthenticated.
    context.verify_mode = ssl.CERT_OPTIONAL
    server = TestServer(app, host="127.0.0.1")
    await server.start_server(ssl=context)
    fake.url = f"https://127.0.0.1:{server.port}"
    yield fake
    await server.close()


PLUGIN = r"""
import json, os, subprocess, sys, time
plan_path, log_path = sys.argv[1], sys.argv[2]
plan = json.loads(open(plan_path).read())
done = sum(1 for _ in open(log_path)) if os.path.exists(log_path) else 0
step = plan[min(done, len(plan) - 1)]
entry = {
    "pid": os.getpid(),
    "session_leader": os.getsid(0) == os.getpid(),
    "stdin": sys.stdin.read(),
    "info": json.loads(os.environ["KUBERNETES_EXEC_INFO"]),
    "extra": os.environ.get("PLUGIN_EXTRA"),
}
if step.get("child"):
    entry["child"] = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]).pid
with open(log_path, "a") as f:
    f.write(json.dumps(entry) + "\n")
time.sleep(step.get("sleep", 0))
sys.stderr.write(step.get("stderr", ""))
if "exit" in step:
    sys.exit(step["exit"])
if "raw" in step:
    sys.stdout.write(step["raw"])
    sys.exit(0)
answer = {
    "apiVersion": step.get("apiVersion", "client.authentication.k8s.io/v1"),
    "kind": step.get("kind", "ExecCredential"),
    "status": step["status"],
}
sys.stdout.write(json.dumps(answer))
"""


class Plugin:
    def __init__(self, directory: Path) -> None:
        self.script = directory / "plugin.py"
        self.script.write_text(PLUGIN)
        self.plan_path = directory / "plan.json"
        self.log_path = directory / "runs.jsonl"

    def plan(self, *steps: dict[str, Any]) -> None:
        self.plan_path.write_text(json.dumps(steps))

    @property
    def runs(self) -> list[dict[str, Any]]:
        if not self.log_path.exists():
            return []
        return [json.loads(line) for line in self.log_path.read_text().splitlines()]

    def user(self, **exec_fields: Any) -> dict[str, Any]:
        return {
            "exec": {
                "apiVersion": V1,
                "command": sys.executable,
                "args": ["-I", str(self.script), str(self.plan_path), str(self.log_path)],
                "interactiveMode": "Never",
                **exec_fields,
            }
        }


@pytest.fixture
def plugin(tmp_path: Path) -> Plugin:
    return Plugin(tmp_path)


Open = Callable[..., Awaitable[KubeAccess]]


@pytest.fixture
async def open_access(tmp_path: Path) -> AsyncIterator[Open]:
    opened: list[KubeAccess] = []

    async def load(
        server: str,
        user: dict[str, Any],
        cluster: dict[str, Any] | None = None,
        *,
        directory: Path | None = None,
    ) -> KubeAccess:
        tls = {"certificate-authority": str(TLS / "ca.pem")} if server.startswith("https") else {}
        config = {
            "apiVersion": "v1",
            "kind": "Config",
            "current-context": "c",
            "clusters": [{"name": "k", "cluster": {"server": server, **tls, **(cluster or {})}}],
            "contexts": [{"name": "c", "context": {"cluster": "k", "user": "u"}}],
            "users": [{"name": "u", "user": user}],
        }
        path = (directory or tmp_path) / "kubeconfig"
        path.write_text(json.dumps(config))
        access = await KubeAccess.load(config_file=str(path))
        opened.append(access)
        return access

    yield load
    for access in opened:
        await access.aclose()


async def get(access: KubeAccess) -> None:
    await KubeApi(access).get("/api/v1/namespaces/ns/pods/p")


def gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


async def until(condition: Callable[[], bool], within_s: float = 10.0) -> None:
    for _ in range(int(within_s / 0.02)):
        if condition():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not reached")


# --- replacing a credential -------------------------------------------------------


@pytest.mark.parametrize(
    ("first", "second", "seen"),
    [
        (token("t1"), cert("client-a"), [("Bearer t1", None), (None, "client-a")]),
        (cert("client-a"), token("t2"), [(None, "client-a"), ("Bearer t2", None)]),
        (cert("client-a"), cert("client-b"), [(None, "client-a"), (None, "client-b")]),
        (token("t1"), token("t2"), [("Bearer t1", None), ("Bearer t2", None)]),
    ],
    ids=["token-to-certificate", "certificate-to-token", "certificate-to-certificate", "token"],
)
async def test_a_refused_credential_is_replaced_whole(
    api: Api,
    plugin: Plugin,
    open_access: Open,
    first: dict[str, Any],
    second: dict[str, Any],
    seen: list[tuple[str | None, str | None]],
) -> None:
    plugin.plan(first, second)
    api.accept = {seen[1]}
    access = await open_access(api.url, plugin.user())
    await get(access)
    await get(access)  # the replacement is cached
    assert api.seen == [*seen, seen[1]]
    assert len(plugin.runs) == 2


async def test_the_exec_upgrade_replaces_a_refused_credential_whole(
    api: Api, plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1"), cert("client-a"))
    api.accept = {(None, "client-a")}
    access = await open_access(api.url, plugin.user())
    transport = PodExecTransport(
        access, namespace="ns", pod="p", container="task", launcher_path="/l"
    )
    proc = await transport.start()
    await proc.abort()
    assert api.seen == [("Bearer t1", None), (None, "client-a")]


@pytest.mark.parametrize(
    ("first", "failure", "third", "message", "expected"),
    [
        (token("t1", PAST), {"exit": 3}, cert("client-a"), "status 3", (None, "client-a")),
        (cert("client-a", PAST), {"status": {}}, token("t3"), "neither", ("Bearer t3", None)),
        (token("t1", PAST), {"status": {"token": ""}}, token("t3"), "neither", ("Bearer t3", None)),
        (cert("client-a", PAST), {"raw": "{"}, cert("client-b"), "not JSON", (None, "client-b")),
    ],
    ids=["token-then-exit", "certificate-then-empty", "token-then-empty-token", "malformed"],
)
async def test_a_failed_replacement_sends_nothing_old(
    api: Api,
    plugin: Plugin,
    open_access: Open,
    first: dict[str, Any],
    failure: dict[str, Any],
    third: dict[str, Any],
    message: str,
    expected: tuple[str | None, str | None],
) -> None:
    plugin.plan(first, failure, third)
    access = await open_access(api.url, plugin.user())  # run 1: already expired
    with pytest.raises(ApiUnavailable, match=message) as info:
        await get(access)  # run 2 fails
    assert info.value.sent is False
    assert api.seen == []
    api.accept = {expected}
    await get(access)  # run 3
    assert api.seen == [expected]


async def test_a_refused_credential_is_never_sent_again_after_a_failed_replacement(
    api: Api, plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1"), {"exit": 3}, cert("client-a"))
    api.accept = {(None, "client-a")}
    access = await open_access(api.url, plugin.user())
    with pytest.raises(ApiUnavailable, match="exited with status 3"):
        await get(access)  # t1 refused, run 2 fails
    await get(access)  # run 3, not t1 again
    assert api.seen == [("Bearer t1", None), (None, "client-a")]


async def test_mixed_credentials_go_out_together(
    api: Api, plugin: Plugin, open_access: Open
) -> None:
    both = cert("client-a")
    both["status"]["token"] = "t1"
    plugin.plan(both)
    api.accept = {("Bearer t1", "client-a")}
    access = await open_access(api.url, plugin.user())
    await get(access)
    assert api.seen == [("Bearer t1", "client-a")]


@pytest.mark.parametrize("kind", ["token", "certificate"])
async def test_expiry_ends_reuse(
    api: Api,
    plugin: Plugin,
    open_access: Open,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    expiry = datetime.datetime(2030, 1, 1, tzinfo=datetime.UTC)
    now = [expiry - datetime.timedelta(microseconds=1)]
    monkeypatch.setattr(kube_module, "_utcnow", lambda: now[0])
    stamp = "2030-01-01T01:00:00+01:00"  # the same moment with an offset
    expected: list[tuple[str | None, str | None]]
    if kind == "token":
        plugin.plan(token("t1", stamp), token("t2"))
        expected = [("Bearer t1", None), ("Bearer t2", None)]
    else:
        plugin.plan(cert("client-a", stamp), cert("client-b"))
        expected = [(None, "client-a"), (None, "client-b")]
    api.accept = set(expected)
    access = await open_access(api.url, plugin.user())
    await get(access)
    assert len(plugin.runs) == 1
    now[0] = expiry
    await get(access)
    assert len(plugin.runs) == 2
    assert api.seen == expected


async def test_a_credential_without_expiry_is_reused_until_refused(
    api: Api, plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1", None), token("t2", None))
    api.accept = {("Bearer t1", None)}
    access = await open_access(api.url, plugin.user())
    for _ in range(3):
        await get(access)
    assert len(plugin.runs) == 1
    api.accept = {("Bearer t2", None)}
    await get(access)
    assert len(plugin.runs) == 2
    assert api.seen == [("Bearer t1", None)] * 4 + [("Bearer t2", None)]


async def test_parallel_refusals_share_one_plugin_run(
    api: Api, plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1"), {"sleep": 0.2, **token("t2")})
    api.accept = {("Bearer t2", None)}
    access = await open_access(api.url, plugin.user())
    await asyncio.gather(*(get(access) for _ in range(5)))
    assert len(plugin.runs) == 2
    assert sorted(api.seen, key=str) == [("Bearer t1", None)] * 5 + [("Bearer t2", None)] * 5


async def test_a_plugin_run_outlives_a_caller_that_stops_waiting(
    plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1", PAST), {"sleep": 0.5, **token("t2")})
    access = await open_access("https://127.0.0.1:9", plugin.user())
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(access.credentials(), 0.05)
    credentials = await access.credentials()
    assert credentials.authorization == "Bearer t2"
    assert len(plugin.runs) == 2


async def test_closing_stops_a_running_plugin_and_its_helpers(
    plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1", PAST), {"sleep": 60, "child": True, **token("t2")})
    access = await open_access("https://127.0.0.1:9", plugin.user())
    waiting = asyncio.create_task(access.credentials())
    await until(lambda: len(plugin.runs) == 2)
    await access.aclose()
    with pytest.raises(CredentialError, match="closed"):
        await waiting
    run = plugin.runs[1]
    await until(lambda: gone(run["pid"]) and gone(run["child"]))


async def test_a_plugin_that_runs_too_long_is_stopped_with_its_helpers(
    plugin: Plugin, open_access: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin.plan(token("t1", PAST), {"sleep": 60, "child": True, **token("t2")})
    access = await open_access("https://127.0.0.1:9", plugin.user())
    monkeypatch.setattr(kube_module, "EXEC_TIMEOUT_S", 0.5)
    with pytest.raises(CredentialError, match=r"did not finish within 0\.5 s"):
        await access.credentials()
    run = plugin.runs[1]
    await until(lambda: gone(run["pid"]) and gone(run["child"]))


# --- how the plugin runs ------------------------------------------------------------


async def test_the_plugin_runs_without_a_terminal(plugin: Plugin, open_access: Open) -> None:
    plugin.plan(token("t1"))
    await open_access(
        "https://127.0.0.1:9",
        plugin.user(interactiveMode="IfAvailable", env=[{"name": "PLUGIN_EXTRA", "value": "x"}]),
    )
    (run,) = plugin.runs
    assert run["stdin"] == ""
    assert run["session_leader"] is True
    assert run["extra"] == "x"
    assert run["info"] == {
        "apiVersion": V1,
        "kind": "ExecCredential",
        "spec": {"interactive": False},
    }


async def test_cluster_information_is_provided_on_request(
    plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(token("t1"))
    cluster = {
        "tls-server-name": "kube.test",
        "proxy-url": "http://127.0.0.1:9",
        "extensions": [
            {"name": "client.authentication.k8s.io/exec", "extension": {"audience": "a"}},
            {"name": "other", "extension": {"x": 1}},
        ],
    }
    await open_access("https://127.0.0.1:9", plugin.user(provideClusterInfo=True), cluster)
    (run,) = plugin.runs
    assert run["info"]["spec"]["cluster"] == {
        "server": "https://127.0.0.1:9",
        "tls-server-name": "kube.test",
        "certificate-authority-data": base64.b64encode((TLS / "ca.pem").read_bytes()).decode(),
        "proxy-url": "http://127.0.0.1:9",
        "config": {"audience": "a"},
    }


async def test_a_relative_command_is_found_next_to_the_kubeconfig(
    tmp_path: Path, plugin: Plugin, open_access: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "conf"
    (directory / "bin").mkdir(parents=True)
    script = directory / "bin" / "plugin"
    script.write_text(f"#!{sys.executable} -I\n{PLUGIN}")
    script.chmod(0o755)
    plugin.plan(token("t1"))
    user = plugin.user()
    user["exec"].update(command="bin/plugin", args=[str(plugin.plan_path), str(plugin.log_path)])
    monkeypatch.chdir(tmp_path)
    await open_access("https://127.0.0.1:9", user, directory=directory)
    assert len(plugin.runs) == 1


async def test_a_missing_plugin_names_its_install_hint(open_access: Open, tmp_path: Path) -> None:
    user = {
        "exec": {
            "apiVersion": V1,
            "command": str(tmp_path / "absent"),
            "installHint": "Install the plugin from example.test.",
            "interactiveMode": "Never",
        }
    }
    with pytest.raises(ConfigurationError, match=r"cannot run .*example\.test"):
        await open_access("https://127.0.0.1:9", user)


@pytest.mark.parametrize(
    ("step", "message"),
    [
        ({"status": {"token": ""}}, "neither a token"),
        ({"status": {"token": None}}, "neither a token"),
        ({"status": {"token": "a b"}}, "characters a header cannot carry"),
        ({"status": {"token": "a\nb"}}, "characters a header cannot carry"),
        ({"status": {"token": 5}}, "token is not a string"),
        ({"status": {"clientCertificateData": pem("client-a.pem")}}, "without the other"),
        ({"status": {"clientKeyData": pem("client-a.key")}}, "without the other"),
        (
            {
                "status": {
                    "clientCertificateData": pem("client-a.pem"),
                    "clientKeyData": pem("client-b.key"),
                }
            },
            "cannot be used",
        ),
        (
            {"status": {"clientCertificateData": "junk", "clientKeyData": "junk"}},
            "cannot be used",
        ),
        (
            {
                "status": {
                    "clientCertificateData": pem("client-a.pem"),
                    "clientKeyData": pem("client-a-encrypted.key"),
                }
            },
            "encrypted",
        ),
        (token("t", "2030-01-01"), "not an RFC 3339 time"),
        (token("t", "2030-01-01t00:00:00z"), "not an RFC 3339 time"),
        (token("t", "2030-13-01T00:00:00Z"), "not a valid time"),
        ({"apiVersion": "client.authentication.k8s.io/v1beta1", **token("t")}, "apiVersion"),
        ({"kind": "Other", **token("t")}, "kind 'Other'"),
        ({"raw": "not json"}, "not JSON"),
        ({"raw": "[]"}, "not a JSON object"),
        ({"raw": json.dumps({"apiVersion": V1, "kind": "ExecCredential"})}, "no status"),
        ({"raw": "x" * (1024 * 1024 + 10)}, "more than 1048576 bytes"),
        ({"exit": 4, "stderr": "boom"}, "exited with status 4: boom"),
    ],
)
async def test_plugin_output_is_validated(
    plugin: Plugin, open_access: Open, step: dict[str, Any], message: str
) -> None:
    plugin.plan(step)
    with pytest.raises(ConfigurationError, match=message):
        await open_access("https://127.0.0.1:9", plugin.user())


async def test_a_client_certificate_needs_an_https_server(
    plugin: Plugin, open_access: Open
) -> None:
    plugin.plan(cert("client-a"))
    with pytest.raises(ConfigurationError, match="plain http:// API server"):
        await open_access("http://127.0.0.1:9", plugin.user())


@pytest.mark.parametrize(
    ("stamp", "expected"),
    [
        ("2030-01-01T00:00:00Z", datetime.datetime(2030, 1, 1, tzinfo=datetime.UTC)),
        (
            "2030-01-01T00:00:00.123456789Z",
            datetime.datetime(2030, 1, 1, 0, 0, 0, 123456, tzinfo=datetime.UTC),
        ),
        (
            "2030-01-01T02:00:00.5+02:00",
            datetime.datetime(2030, 1, 1, 0, 0, 0, 500000, datetime.UTC),
        ),
        ("2029-12-31T23:00:00-01:00", datetime.datetime(2030, 1, 1, tzinfo=datetime.UTC)),
        (None, None),
    ],
)
def test_expiration_timestamps_read_as_rfc_3339(
    stamp: str | None, expected: datetime.datetime | None
) -> None:
    assert kube_module._expiry(stamp) == expected


# --- kubeconfig rules ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ({"token": "t"}, "exec plugin and token; .*keep only one"),
        ({"tokenFile": "/f"}, "tokenFile"),
        ({"client-certificate-data": "eA==", "client-key-data": "eA=="}, "client-certificate-data"),
        ({"username": "u", "password": "p"}, "username, password"),
        ({"auth-provider": {"name": "oidc"}}, "auth-provider"),
        ({"as": "someone"}, "impersonation is not supported"),
    ],
)
async def test_an_exec_plugin_stands_alone(
    plugin: Plugin, open_access: Open, extra: dict[str, Any], message: str
) -> None:
    plugin.plan(token("t1"))
    with pytest.raises(ConfigurationError, match=message):
        await open_access("https://127.0.0.1:9", {**plugin.user(), **extra})
    assert plugin.runs == []


async def test_impersonation_is_refused(open_access: Open) -> None:
    with pytest.raises(ConfigurationError, match="as-groups; impersonation"):
        await open_access("https://127.0.0.1:9", {"token": "t", "as-groups": ["g"]})


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"interactiveMode": "Always"}, "needs a terminal"),
        ({"interactiveMode": "Sometimes"}, "unknown interactiveMode"),
        ({"apiVersion": "client.authentication.k8s.io/v1alpha1"}, "apiVersion"),
        ({"command": ""}, "has no command"),
        ({"args": "x"}, "args must be a list"),
        ({"env": [{"name": "A"}]}, "env must be a list"),
        ({"provideClusterInfo": "yes"}, "true or false"),
    ],
)
async def test_exec_settings_are_validated(
    plugin: Plugin, open_access: Open, fields: dict[str, Any], message: str
) -> None:
    plugin.plan(token("t1"))
    with pytest.raises(ConfigurationError, match=message):
        await open_access("https://127.0.0.1:9", plugin.user(**fields))
    assert plugin.runs == []


async def test_a_token_file_is_read_without_surrounding_whitespace(
    api: Api, open_access: Open, tmp_path: Path
) -> None:
    path = tmp_path / "token"
    path.write_text("abc\n")
    api.accept = {("Bearer abc", None)}
    access = await open_access(api.url, {"tokenFile": str(path)})
    await get(access)
    assert api.seen == [("Bearer abc", None)]


async def test_a_token_a_header_cannot_carry_is_refused(open_access: Open) -> None:
    with pytest.raises(ConfigurationError, match="cannot be sent in a header"):
        await open_access("https://127.0.0.1:9", {"token": "a\x01b"})


async def test_a_static_client_certificate_is_used(api: Api, open_access: Open) -> None:
    api.accept = {(None, "client-a")}
    user = {
        "client-certificate": str(TLS / "client-a.pem"),
        "client-key": str(TLS / "client-a.key"),
    }
    access = await open_access(api.url, user)
    await get(access)
    assert api.seen == [(None, "client-a")]


async def test_an_encrypted_static_key_is_refused_without_a_prompt(open_access: Open) -> None:
    user = {
        "client-certificate": str(TLS / "client-a.pem"),
        "client-key": str(TLS / "client-a-encrypted.key"),
    }
    with pytest.raises(ConfigurationError, match="encrypted"):
        await open_access("https://127.0.0.1:9", user)


async def test_a_missing_kubeconfig_is_a_configuration_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="no kubeconfig file found"):
        await KubeAccess.load(config_file=str(tmp_path / "absent"))


# --- proxies ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case",
    VECTORS["cases"],
    ids=[f"{c['url']} {sorted(c['env'].items())}" for c in VECTORS["cases"]],
)
def test_environment_proxy_matches_go(case: dict[str, Any]) -> None:
    if case.get("error"):
        with pytest.raises(ConfigurationError, match="CGI"):
            environment_proxy(case["url"], case["env"])
    else:
        assert environment_proxy(case["url"], case["env"]) == case["proxy"]


def test_an_unparseable_proxy_variable_is_refused() -> None:
    # Go would connect directly; a proxy setting that cannot be used stops here.
    env = {"HTTPS_PROXY": "http://user:secret@[::1"}
    with pytest.raises(ConfigurationError, match="cannot be parsed") as info:
        environment_proxy("https://api.example.com", env)
    assert "secret" not in str(info.value)


@pytest.fixture
def clean_proxy_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("REQUEST_METHOD", raising=False)
    return monkeypatch


@pytest.mark.parametrize(
    ("server", "cluster", "env", "shown"),
    [
        (
            "https://kube.test:6443",
            {"proxy-url": "socks5://user:secret@proxy.test:1080/path?q=secret"},
            {},
            "socks5://proxy.test:1080 from proxy-url",
        ),
        (
            "https://kube.test:6443",
            {},
            {"HTTPS_PROXY": "https://user:secret@proxy.test:3128"},
            "https://proxy.test:3128 from the proxy environment",
        ),
        (
            "http://kube.test:8080",
            {},
            {"HTTP_PROXY": "http://user:secret@proxy.test:3128"},
            "http://proxy.test:3128 from the proxy environment",
        ),
    ],
)
async def test_proxy_errors_never_show_credentials(
    open_access: Open,
    clean_proxy_env: pytest.MonkeyPatch,
    server: str,
    cluster: dict[str, Any],
    env: dict[str, str],
    shown: str,
) -> None:
    for name, value in env.items():
        clean_proxy_env.setenv(name, value)
    with pytest.raises(ConfigurationError) as info:
        await open_access(server, {"token": "t"}, cluster)
    text = str(info.value)
    assert shown in text
    assert "secret" not in text
    assert "user" not in text


@pytest.mark.parametrize(
    ("cluster", "env"),
    [({}, {"HTTP_PROXY": "http://proxy.test:3128"}), ({"proxy-url": "http://proxy.test:3128"}, {})],
)
async def test_a_plain_http_server_behind_a_proxy_is_refused(
    open_access: Open,
    clean_proxy_env: pytest.MonkeyPatch,
    cluster: dict[str, Any],
    env: dict[str, str],
) -> None:
    for name, value in env.items():
        clean_proxy_env.setenv(name, value)
    with pytest.raises(ConfigurationError, match="only supported without a proxy"):
        await open_access("http://kube.test:8080", {"token": "t"}, cluster)


async def test_a_plain_http_server_exempt_from_the_proxy_is_reached_directly(
    open_access: Open, clean_proxy_env: pytest.MonkeyPatch
) -> None:
    clean_proxy_env.setenv("HTTP_PROXY", "http://proxy.test:3128")
    clean_proxy_env.setenv("NO_PROXY", "kube.test")
    access = await open_access("http://kube.test:8080", {"token": "t"})
    assert access.proxy is None


async def test_a_cgi_environment_refuses_the_http_proxy(
    open_access: Open, clean_proxy_env: pytest.MonkeyPatch
) -> None:
    clean_proxy_env.setenv("HTTP_PROXY", "http://proxy.test:3128")
    clean_proxy_env.setenv("NO_PROXY", "kube.test")
    clean_proxy_env.setenv("REQUEST_METHOD", "GET")
    with pytest.raises(ConfigurationError, match="CGI"):
        await open_access("http://kube.test:8080", {"token": "t"})


# --- requests go out once -------------------------------------------------------------


@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE"])
async def test_an_unanswered_request_is_not_sent_again(open_access: Open, method: str) -> None:
    # aiohttp would repeat these once on a fresh connection; a PUT that was
    # stored would then come back as a conflict.
    requests: list[bytes] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        requests.append(head)
        length = next(
            (
                int(line.split(b":")[1])
                for line in head.split(b"\r\n")
                if line.lower().startswith(b"content-length:")
            ),
            0,
        )
        await reader.readexactly(length)
        writer.close()

    raw = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        access = await open_access(
            f"http://127.0.0.1:{raw.sockets[0].getsockname()[1]}", {"token": "t"}
        )
        body = {"metadata": {"name": "x"}} if method != "GET" else None
        with pytest.raises(ApiUnavailable) as info:
            await KubeApi(access).request(method, "/api/v1/namespaces/ns/configmaps/x", body=body)
    finally:
        raw.close()
        await raw.wait_closed()
    assert info.value.sent is True
    assert len(requests) == 1


async def test_an_untrusted_api_server_certificate_is_permanent(
    api: Api, open_access: Open
) -> None:
    api.accept.add(("Bearer t", None))
    # A trust anchor that did not sign the server's certificate.
    access = await open_access(
        api.url, {"token": "t"}, {"certificate-authority": str(TLS / "client-b.pem")}
    )
    with pytest.raises(ApiUnavailable, match="not trusted") as info:
        await get(access)
    assert (info.value.sent, info.value.permanent) == (False, True)
    assert api.seen == []
