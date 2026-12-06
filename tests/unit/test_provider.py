"""The Inspect provider over the fake API and a scripted launcher (DESIGN.md, 11.1, 12.9).

Claims bind through :mod:`tests.unit.kube_fake`; each bound pod's sessions
run the scripts queued for its warm pool (:mod:`tests.unit.launcher_fake`).
"""

from __future__ import annotations

import json
import math
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import anyio
import pytest
import pytest_asyncio

from tests.unit.kube_fake import Controller, FakeApi, write_kubeconfig
from tests.unit.launcher_fake import (
    INSTANCE,
    FakeTransport,
    Launcher,
    Script,
    Spawner,
    doc,
    err,
    exec_script,
    parse_tlv,
)
from trialpool import core as core_mod
from trialpool import holder as holder_mod
from trialpool import lifecycle as lc
from trialpool import protocol as p
from trialpool import provider
from trialpool.config import EnvironmentSpec, TrialpoolConfig
from trialpool.core import CoreSettings, SandboxCore
from trialpool.errors import ConfigurationError, InfraError, PoolMissError, TransportError
from trialpool.holder import FENCED, RETAINED, state_of
from trialpool.identity import ANN_SAMPLE, ANN_STATE
from trialpool.kubeapi import CLAIMS, LEASES, PODS, WARM_POOLS, path
from trialpool.lifecycle import Binding
from trialpool.provider import TrialpoolSandboxEnvironment as Env

NS = "ns"
CLAIMS_PATH = path(CLAIMS, NS)
LEASES_PATH = path(LEASES, NS)
PODS_PATH = path(PODS, NS)
PROBE = {
    "uid": 1000,
    "gid": 1000,
    "groups": [1000],
    "no_new_privs": True,
    "arch": "arm64",
    "release": "6.8",
}

Seen = list[tuple[dict[int, list[bytes]], dict[int, list[bytes]], bytes]]


@dataclass
class Rig:
    api: FakeApi
    controller: Controller
    #: Session scripts by warm pool; the last one repeats.
    scripts: dict[str, list[Script]] = field(default_factory=dict)
    transports: dict[str, FakeTransport] = field(default_factory=dict)

    def claims(self) -> list[dict[str, Any]]:
        return self.api.items(CLAIMS_PATH)

    def leases(self) -> list[dict[str, Any]]:
        return self.api.items(LEASES_PATH)

    def assert_released(self) -> None:
        assert self.claims() == []
        assert self.leases() == []


async def until(done: Callable[[], object], timeout: float = 5) -> None:  # noqa: ASYNC109
    """Wait for state that the fake API or a background task changes."""
    with anyio.fail_after(timeout):
        while not done():  # noqa: ASYNC110 - no event exists for these changes
            await anyio.sleep(0.01)


def meta(value: Any) -> dict[str, str]:
    """Sample metadata with provider data; Inspect types the values as ``str``."""
    return cast(dict[str, str], {"trialpool": value})


def config(**settings: Any) -> TrialpoolConfig:
    values: dict[str, Any] = {
        "namespace": NS,
        "environments": {
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/w")
        },
        "ready_timeout_s": 2.0,
    }
    values.update(settings)
    return TrialpoolConfig(**values)


@pytest.fixture
async def tg() -> AsyncIterator[Spawner]:
    spawner = Spawner()
    yield spawner
    await spawner.close()


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lc, "POST_BACKOFF_S", (0.0, 0.0, 0.0, 0.0))
    monkeypatch.setattr(lc, "POLL_S", 0.02)
    monkeypatch.setattr(core_mod, "RESERVE_S", 0.5)
    monkeypatch.setattr(core_mod, "ACK_S", 0.3)
    monkeypatch.setattr(core_mod, "RETRY_BACKOFF_S", (0.01, 0.01))


@pytest_asyncio.fixture
async def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tg: Spawner) -> AsyncIterator[Rig]:
    api = FakeApi()
    server = await api.start()
    monkeypatch.setenv("KUBECONFIG", write_kubeconfig(tmp_path, server))
    the_rig = Rig(api, Controller(api, NS))

    def transport(access: Any, cfg: TrialpoolConfig, binding: Binding) -> FakeTransport:
        pool = binding.pod_name.rsplit("-", 1)[0]
        fake = FakeTransport(tg, *the_rig.scripts[pool])
        the_rig.transports[binding.pod_name] = fake
        return fake

    monkeypatch.setattr(provider, "_transport", transport)
    try:
        yield the_rig
    finally:
        state = provider._loop_state()
        for environment in list(state.environments):
            await environment._retire("end of test")
        state.environments.clear()
        state.tasks.clear()
        await state.close_if_idle()
        await api.close()


def probe_script(probe: dict[str, Any] = PROBE, seen: Seen | None = None) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        bind = await side.bind()
        header = parse_tlv(await side.expect(p.HEADER))
        if seen is not None:
            seen.append((bind, header, b""))
        await side.result(doc("probe", "ok", effects="none", probe=probe))

    return script


def write_script(seen: Seen) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        bind = await side.bind()
        header = parse_tlv(await side.expect(p.HEADER))
        await side.start_io()
        data = await side.read_input()
        seen.append((bind, header, data))
        await side.result(doc("write", "ok"))

    return script


def hanging_script(after_header: bool = True) -> Script:
    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        if after_header:
            await side.expect(p.HEADER)
            await side.start_io()
        await anyio.sleep_forever()

    return script


# --- sample data (11.1) ----------------------------------------------------------------


def test_sample_data_is_compact_utf8_json() -> None:
    value = {"é": [1.5, None, True], "n": 42}
    payloads = provider.sample_payloads({"trialpool": {"default": value}, "other": 1}, config())
    assert payloads == {
        "default": json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
    }
    assert provider.sample_payloads({"other": 1}, config()) == {}


def _cycle() -> dict[str, Any]:
    value: dict[str, Any] = {}
    value["self"] = value
    return value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ([1], "must map environment names"),
        ({"aux": 1}, "not a configured environment"),
        ({1: 1}, "not a configured environment"),
        ({"default": {1: "a"}}, "non-string object key 1"),
        ({"default": [{"a": {None: 1}}]}, "non-string object key None"),
        ({"default": {(1, 2): "a"}}, "not encodable"),
        ({"default": math.nan}, "not encodable"),
        ({"default": [math.inf]}, "not encodable"),
        ({"default": {1, 2}}, "not encodable"),
        ({"default": _cycle()}, "not encodable"),
        ({"default": "\udcff"}, "not encodable"),
        ({"default": "x" * (1 << 20)}, "the limit is 1048576"),
    ],
)
def test_invalid_sample_data_is_refused(value: Any, message: str) -> None:
    with pytest.raises(ConfigurationError, match=message):
        provider.sample_payloads({"trialpool": value}, config())


def test_sample_data_up_to_the_limit_is_accepted() -> None:
    payloads = provider.sample_payloads({"trialpool": {"default": "x" * ((1 << 20) - 2)}}, config())
    assert len(payloads["default"]) == 1 << 20


async def test_invalid_sample_data_fails_before_any_claim(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    with pytest.raises(ConfigurationError):
        await Env.sample_init("task-a", config(), meta({"default": math.nan}))
    assert rig.api.requests == []


# --- the reserved path (11.1) ---------------------------------------------------------------


def bare_environment(tg: Spawner, *scripts: Script, workdir: str = "/w") -> Env:
    core = SandboxCore(
        FakeTransport(tg, *scripts),
        CoreSettings(workdir=workdir),
        lifetime_deadline=anyio.current_time() + 3600,
        limiter=anyio.Semaphore(4),
        instance=INSTANCE,
    )
    return Env(
        name="default",
        config=config(),
        lifecycle=cast(Any, None),
        allocation=cast(Any, None),
        core=core,
        owner="",
        sample=None,
    )


@pytest.mark.parametrize(
    "file",
    [
        ".trialpool/sample.json",
        "/w/.trialpool/sample.json",
        "//w/./.trialpool//sample.json",
        "sub/../.trialpool/sample.json",
        "../w/.trialpool/sample.json",
        ".trialpool",
        ".trialpool/",
        "/w",
        ".",
        "",
        "/",
        "/..",
    ],
)
async def test_the_sample_file_and_its_ancestors_are_reserved(tg: Spawner, file: str) -> None:
    environment = bare_environment(tg, write_script([]))
    with pytest.raises(PermissionError, match="reserved"):
        await environment.write_file(file, "x")
    assert cast(FakeTransport, environment.core.transport).sessions == 0


@pytest.mark.parametrize(
    "file",
    [".trialpool/other.json", "/w/.trialpool/sample.json.bak", "/srv/.trialpool/sample.json"],
)
async def test_other_paths_are_written(tg: Spawner, file: str) -> None:
    seen: Seen = []
    environment = bare_environment(tg, write_script(seen))
    await environment.write_file(file, "x")
    assert seen[0][1][p.TAG_PATH] == [file.encode()]
    assert seen[0][2] == b"x"


# --- sample_init and sample_cleanup ---------------------------------------------------------


async def test_a_sample_is_bound_probed_and_given_its_data(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.controller.add_pool("pool-b", 1)
    seen: Seen = []
    calls: list[dict[int, list[bytes]]] = []

    def checks(bind: dict[int, list[bytes]], header: dict[int, list[bytes]]) -> None:
        calls.append(bind)
        assert header[p.TAG_WORKDIR] == [b"/w"]

    rig.scripts["pool-a"] = [
        probe_script(seen=seen),
        write_script(seen),
        exec_script(b"ok\n", checks=checks),
        exec_script(checks=checks),
    ]
    rig.scripts["pool-b"] = [probe_script()]
    cfg = config(
        environments={
            "aux": EnvironmentSpec(warm_pool="pool-b", container="task", working_dir="/srv"),
            "default": EnvironmentSpec(
                warm_pool="pool-a", container="task", working_dir="/w", default_user="nonroot"
            ),
        }
    )
    data = {"answer": 42, "é": [1.5, None]}
    environments = await Env.sample_init("task-a", cfg, meta({"default": data}))

    assert list(environments) == ["default", "aux"]
    default = cast(Env, environments["default"])
    probe, write = seen
    assert probe[0][p.TAG_USER] == [b"nonroot"]
    assert probe[1][p.TAG_WORKDIR] == [b"/w"]
    assert write[0][p.TAG_USER] == [b"nonroot"]
    assert write[1][p.TAG_PATH] == [b"/w/.trialpool/sample.json"]
    assert write[2] == json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()
    assert default.core.instance == INSTANCE
    assert default.allocation.binding is not None
    assert default.allocation.binding.instance == INSTANCE
    # One call ID stands in for the sample outside Inspect (12.1).
    samples = {c["metadata"]["annotations"][ANN_SAMPLE] for c in rig.claims()}
    assert len(rig.claims()) == 2
    assert len(samples) == 1

    result = await default.exec(["true"])
    assert result.success
    assert result.stdout == "ok\n"
    assert calls[0][p.TAG_USER] == [b"nonroot"]
    await default.exec(["true"], user="root")
    assert calls[1][p.TAG_USER] == [b"root"]
    assert default in provider._loop_state().environments

    await Env.sample_cleanup("task-a", cfg, environments, False)
    rig.assert_released()
    assert provider._loop_state().environments == set()
    with pytest.raises(TransportError) as info:
        await default.exec(["true"])
    assert info.value.kind == "closed"


async def test_the_template_working_directory_is_the_default(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)

    def pin(pod: dict[str, Any]) -> None:
        pod["spec"]["containers"][0]["workingDir"] = "/home/agent"

    rig.api.update(PODS_PATH, "pool-a-0", pin)
    seen: Seen = []
    rig.scripts["pool-a"] = [probe_script(seen=seen)]
    cfg = config(environments={"default": EnvironmentSpec(warm_pool="pool-a", container="task")})
    environments = await Env.sample_init("task-a", cfg, {})
    assert seen[0][1][p.TAG_WORKDIR] == [b"/home/agent"]
    await Env.sample_cleanup("task-a", cfg, environments, False)


async def test_no_working_directory_is_a_configuration_error(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    cfg = config(environments={"default": EnvironmentSpec(warm_pool="pool-a", container="task")})
    with pytest.raises(ConfigurationError, match="no working directory"):
        await Env.sample_init("task-a", cfg, {})
    rig.assert_released()


async def test_a_failing_environment_rolls_back_the_sample(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.controller.add_pool("pool-b", 1)

    async def bad_workdir(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.result(doc("probe", "error", effects="none", error=err("cwd", 2, "chdir")))

    rig.scripts["pool-a"] = [probe_script()]
    rig.scripts["pool-b"] = [bad_workdir]
    cfg = config(
        environments={
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/w"),
            "aux": EnvironmentSpec(warm_pool="pool-b", container="task", working_dir="/nope"),
        }
    )
    with pytest.raises(ConfigurationError, match="/nope"):
        await Env.sample_init("task-a", cfg, {})
    rig.assert_released()
    assert provider._loop_state().environments == set()


async def test_a_pool_miss_rolls_back_every_environment(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.controller.add_pool("pool-b", 0)
    # The miss comes after the warm environment's first probe, so the outcome
    # does not depend on how far that probe got when the miss cancelled it.
    miss = rig.api.hold("GET", rf"^{path(WARM_POOLS, NS, 'pool-b')}$")
    probe = probe_script()

    async def probe_then_miss(side: Launcher) -> None:
        await probe(side)
        miss.release.set()

    rig.scripts["pool-a"] = [probe_then_miss]
    rig.scripts["pool-b-cold"] = [probe_script()]
    cfg = config(
        environments={
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/w"),
            "aux": EnvironmentSpec(warm_pool="pool-b", container="task", working_dir="/w"),
        }
    )
    with pytest.raises(PoolMissError):
        await Env.sample_init("task-a", cfg, {})
    rig.assert_released()


async def test_a_binding_changed_during_the_first_probe_is_refused(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)

    def restart(pod: dict[str, Any]) -> None:
        pod["status"]["containerStatuses"][0]["restartCount"] = 1

    async def script(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        # The container restarts after the checks that precede the HEADER.
        rig.api.update(PODS_PATH, "pool-a-0", restart)
        await side.result(doc("probe", "ok", effects="none", probe=PROBE))

    rig.scripts["pool-a"] = [script]
    with pytest.raises(InfraError, match="after the first probe") as info:
        await Env.sample_init("task-a", config(), {})
    assert info.value.phase == "probe"
    rig.assert_released()


async def test_a_failed_sample_data_write_fails_initialization(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)

    async def refused(side: Launcher) -> None:
        await side.hello()
        await side.bind()
        await side.expect(p.HEADER)
        await side.start_io()
        await side.read_input()
        await side.result(doc("write", "error", error=err("file", 13, "open"), cleanup=None))

    rig.scripts["pool-a"] = [probe_script(), refused]
    with pytest.raises(InfraError, match=r"writing /w/\.trialpool/sample\.json failed") as info:
        await Env.sample_init("task-a", config(), meta({"default": [1]}))
    assert info.value.phase == "inject"
    rig.assert_released()


async def test_a_root_default_user_fails_the_hardened_profile(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script({**PROBE, "uid": 0})]
    cfg = config(
        isolation_profile="hardened",
        environments={
            "default": EnvironmentSpec(
                warm_pool="pool-a", container="task", working_dir="/w", default_user="agent"
            )
        },
    )
    with pytest.raises(ConfigurationError, match="UID 0"):
        await Env.sample_init("task-a", cfg, {})
    rig.assert_released()


async def test_the_launcher_directory_cannot_take_sample_data(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    cfg = config(
        environments={
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/")
        }
    )
    with pytest.raises(ConfigurationError, match="launcher directory"):
        await Env.sample_init("task-a", cfg, meta({"default": 1}))
    rig.assert_released()


async def test_a_cancelled_sample_init_rolls_back(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.controller.add_pool("pool-b", 1)
    rig.scripts["pool-a"] = [probe_script()]
    rig.scripts["pool-b"] = [hanging_script(after_header=False)]
    cfg = config(
        environments={
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/w"),
            "aux": EnvironmentSpec(warm_pool="pool-b", container="task", working_dir="/w"),
        }
    )
    with anyio.move_on_after(1.0) as scope:
        await Env.sample_init("task-a", cfg, {})
    assert scope.cancelled_caught
    rig.assert_released()


async def test_sessions_open_at_cleanup_are_cancelled_and_fenced(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(provider, "DRAIN_S", 0.2)
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script(), hanging_script()]
    cfg = config()
    environments = await Env.sample_init("task-a", cfg, {})
    default = cast(Env, environments["default"])
    outcome: list[BaseException] = []

    async def run() -> None:
        try:
            await default.exec(["sleep", "infinity"])
        except TransportError as exc:
            outcome.append(exc)

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(run)
            await until(lambda: default.core.active_sessions)
            await Env.sample_cleanup("task-a", cfg, environments, True)
    assert default.core.fenced_kind == "cleanup"
    assert len(outcome) == 1
    rig.assert_released()


# --- fences and holder loss (7.6, 12.5) -----------------------------------------------------


async def test_a_fence_retires_the_claim_and_waits_for_the_pod(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    environments = await Env.sample_init("task-a", config(), {})
    default = cast(Env, environments["default"])

    def linger(pod: dict[str, Any]) -> None:
        # Kept from garbage collection, so the pod outlives its claim for a while.
        pod["metadata"]["ownerReferences"] = []

    rig.api.update(PODS_PATH, "pool-a-0", linger)

    async def terminate() -> None:
        await anyio.sleep(0.3)
        rig.api.remove(PODS_PATH, "pool-a-0")

    async with anyio.create_task_group() as tg:
        tg.start_soon(terminate)
        await default.core.fence("launcher integrity failure", "integrity")
        # The fence holds until the bound pod is gone (7.6).
        assert rig.api.get(PODS_PATH, "pool-a-0") is None
    rig.assert_released()
    assert default.allocation.finished == "retired"


async def test_losing_the_holder_fences_and_retires(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(holder_mod, "RENEW_INTERVAL_S", 0.05)
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    environments = await Env.sample_init("task-a", config(), {})
    default = cast(Env, environments["default"])
    lease = rig.leases()[0]["metadata"]["name"]

    def fence(obj: dict[str, Any]) -> None:
        obj["metadata"]["annotations"][ANN_STATE] = FENCED

    retired = anyio.Event()
    retire = default.lifecycle.retire

    async def observed(allocation: Any, **settings: Any) -> None:
        try:
            await retire(allocation, **settings)
        finally:
            retired.set()

    monkeypatch.setattr(default.lifecycle, "retire", observed)
    rig.api.update(LEASES_PATH, lease, fence)
    with anyio.fail_after(5):
        await retired.wait()
    assert default.core.fenced_kind == "holder_lost"
    assert rig.claims() == []
    # The Lease is left to GC: without authority it may be another worker's (12.5).
    assert [state_of(item) for item in rig.leases()] == [FENCED]


# --- task_init and task_cleanup -------------------------------------------------------------


async def test_task_init_checks_every_pool(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    cfg = config(
        environments={
            "default": EnvironmentSpec(warm_pool="pool-a", container="task", working_dir="/w"),
            "aux": EnvironmentSpec(warm_pool="pool-b", container="task", working_dir="/w"),
        }
    )
    with pytest.raises(ConfigurationError, match="pool-b does not exist"):
        await Env.task_init("startup", cfg)
    assert +provider._loop_state().tasks == {}
    await Env.task_init("startup", config())
    assert sum(provider._loop_state().tasks.values()) == 1
    assert rig.api.requests
    assert all(method == "GET" for method, _ in rig.api.requests)


async def test_task_cleanup_retires_leftovers(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    cfg = config()
    await Env.task_init("startup", cfg)
    await Env.sample_init("task-a", cfg, {})
    await Env.task_cleanup("shutdown", cfg, True)
    rig.assert_released()
    assert provider._loop_state().environments == set()
    assert provider._loop_state().accesses == {}


async def test_task_cleanup_without_cleanup_retains(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    cfg = config()
    await Env.task_init("startup", cfg)
    environments = await Env.sample_init("task-a", cfg, {})
    default = cast(Env, environments["default"])
    await Env.task_cleanup("shutdown", cfg, False)
    assert len(rig.claims()) == 1
    assert [state_of(item) for item in rig.leases()] == [RETAINED]
    assert default.allocation.finished == "retained"
    assert provider._loop_state().environments == set()


async def test_task_cleanup_leaves_another_open_run_alone(rig: Rig) -> None:
    rig.controller.add_pool("pool-a", 1)
    rig.scripts["pool-a"] = [probe_script()]
    cfg = config()
    await Env.task_init("startup", cfg)
    await Env.task_init("startup", cfg)
    await Env.sample_init("task-a", cfg, {})
    await Env.task_cleanup("shutdown", cfg, True)
    assert len(rig.claims()) == 1
    assert len(rig.leases()) == 1
    await Env.task_cleanup("shutdown", cfg, True)
    rig.assert_released()
