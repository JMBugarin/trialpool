"""The ``trialpool`` sandbox environment (DESIGN.md, 11.1 and 12.9).

``sample_init`` allocates every configured environment concurrently, each
with its own holder Lease, then binds, probes and writes the sample's
provider data. Every operation afterwards runs through a :class:`SandboxCore`
over a :class:`BoundTransport`, which verifies the binding before the
session opens and again after READY (12.6). A fenced environment is retired
at once, also with cleanup disabled (7.6). ``sample_cleanup`` drains and
retires; ``task_cleanup`` handles what this process still holds for the
configuration: leftovers with cleanup enabled, retention without.

State is kept per event loop: one Kubernetes access per kubeconfig context,
one session limiter per ``exec_concurrency`` value (7.8), and the live
environments with the sample and configuration that own them.
"""

from __future__ import annotations

import asyncio
import datetime
import errno
import json
import logging
import os
import posixpath
import time
import weakref
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, overload

import anyio
from inspect_ai.util import (
    ExecResult,
    SandboxConnection,
    SandboxEnvironment,
    SandboxEnvironmentConfigType,
    SandboxUserUnsupportedError,
    sandboxenv,
)
from pydantic import BaseModel

from trialpool import identity as ids
from trialpool.config import CONFIG_FILES, EnvironmentSpec, TrialpoolConfig
from trialpool.core import CoreSettings, ProbeReport, SandboxCore
from trialpool.errors import ConfigurationError, InfraError, TrialpoolError
from trialpool.gc import collect
from trialpool.kube import KubeAccess
from trialpool.kubeapi import WARM_POOLS, ApiError, ApiUnavailable, KubeApi, path
from trialpool.lifecycle import Allocation, Binding, Lifecycle
from trialpool.transport import BindingError, Transport
from trialpool.transport.bound import BoundTransport
from trialpool.transport.podexec import PodExecTransport

log = logging.getLogger(__name__)

#: The sample metadata key that carries provider data (11.1).
METADATA_KEY = "trialpool"
#: Where that data lands, relative to WORKDIR (11.1).
SAMPLE_FILE = ".trialpool/sample.json"
#: The largest encoded value per environment.
SAMPLE_FILE_BYTES = 1 << 20
#: How long sample cleanup waits for open sessions before it cancels them.
DRAIN_S = 10.0


def resolve_config(config: SandboxEnvironmentConfigType | None) -> TrialpoolConfig:
    """Turn Inspect's sandbox config (a model or a file path) into ours."""
    if isinstance(config, TrialpoolConfig):
        return config
    if isinstance(config, str):
        return TrialpoolConfig.from_file(Path(config))
    if config is None:
        raise ValueError(
            "trialpool needs a configuration: pass a TrialpoolConfig or a path "
            f"to one of {', '.join(CONFIG_FILES)}"
        )
    raise TypeError(f"unsupported trialpool config type: {type(config).__name__}")


# --- sample data (11.1) -------------------------------------------------------------


def sample_payloads(metadata: Mapping[str, Any], config: TrialpoolConfig) -> dict[str, bytes]:
    """Validate and encode the reserved metadata key, before any claim (11.1).

    The value maps configured environment names to JSON values. Each value
    is encoded as compact UTF-8 JSON of at most 1 MiB.
    """
    if METADATA_KEY not in metadata:
        return {}
    raw = metadata[METADATA_KEY]
    if not isinstance(raw, Mapping):
        raise ConfigurationError(
            f"sample metadata {METADATA_KEY!r} must map environment names to JSON values"
        )
    payloads: dict[str, bytes] = {}
    for name, value in raw.items():
        if not isinstance(name, str) or name not in config.environments:
            raise ConfigurationError(
                f"sample metadata {METADATA_KEY!r} names {name!r}, which is not a configured "
                f"environment ({', '.join(config.environments)})"
            )
        where = f"sample metadata {METADATA_KEY}[{name!r}]"
        try:
            text = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            data = text.encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            # Unsupported types, non-finite numbers, cycles, unpaired surrogates.
            raise ConfigurationError(f"{where} is not encodable as JSON: {exc}") from None
        _check_keys(value, where)
        if len(data) > SAMPLE_FILE_BYTES:
            raise ConfigurationError(
                f"{where} encodes to {len(data)} bytes; the limit is {SAMPLE_FILE_BYTES}"
            )
        payloads[name] = data
    return payloads


def _check_keys(value: Any, where: str) -> None:
    """Refuse object keys that JSON would silently turn into strings.

    Runs after encoding succeeded, so the value has no cycles.
    """
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, Mapping):
            for key, child in item.items():
                if not isinstance(key, str):
                    raise ConfigurationError(f"{where} has a non-string object key {key!r}")
                stack.append(child)
        elif isinstance(item, list | tuple):
            stack.extend(item)


def _components(file: str, workdir: str) -> tuple[str, ...]:
    """``file`` resolved lexically against ``workdir``, as path components."""
    joined = file if file.startswith("/") else f"{workdir}/{file}"
    parts: list[str] = []
    for part in joined.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
            continue
        parts.append(part)
    return tuple(parts)


def _overlaps(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
    return a[: len(b)] == b or b[: len(a)] == a


# --- per-loop state ------------------------------------------------------------------


@dataclass
class _Loop:
    """What one event loop shares among samples (7.8, 12.9)."""

    accesses: dict[tuple[str | None, str | None], asyncio.Task[KubeAccess]] = field(
        default_factory=dict
    )
    limiters: dict[int, anyio.Semaphore] = field(default_factory=dict)
    environments: set[TrialpoolSandboxEnvironment] = field(default_factory=set)
    #: Open ``task_init`` invocations by configuration.
    tasks: Counter[str] = field(default_factory=Counter)
    #: ``sample_init`` calls in progress.
    starting: int = 0

    async def access(self, context: str | None) -> KubeAccess:
        """One :class:`KubeAccess` per context; concurrent callers share one load."""
        key = (context, os.environ.get("KUBECONFIG"))
        task = self.accesses.get(key)
        if task is None or (task.done() and (task.cancelled() or task.exception() is not None)):
            task = asyncio.get_running_loop().create_task(KubeAccess.load(context))
            self.accesses[key] = task
        # A cancelled caller leaves the shared load running for the others.
        return await asyncio.shield(task)

    def limiter(self, size: int) -> anyio.Semaphore:
        if size not in self.limiters:
            self.limiters[size] = anyio.Semaphore(size)
        return self.limiters[size]

    async def close_if_idle(self) -> None:
        """Close every Kubernetes access once nothing in this loop uses one."""
        if +self.tasks or self.environments or self.starting:
            return
        tasks, self.accesses = list(self.accesses.values()), {}
        for task in tasks:
            if task.done() and not task.cancelled() and task.exception() is None:
                await task.result().aclose()
            elif not task.done():
                task.cancel()


_LOOPS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _Loop] = weakref.WeakKeyDictionary()


def _loop_state() -> _Loop:
    loop = asyncio.get_running_loop()
    state = _LOOPS.get(loop)
    if state is None:
        state = _LOOPS[loop] = _Loop()
    return state


def _owner(config: TrialpoolConfig) -> str:
    """The key ``task_init`` and ``task_cleanup`` share: Inspect passes them no task name."""
    return config.model_dump_json()


def _lifetime_deadline(shutdown_time: str) -> float:
    """The claim's shutdownTime on the ``time.monotonic()`` clock."""
    shutdown = datetime.datetime.strptime(shutdown_time, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=datetime.UTC
    )
    remaining = (shutdown - datetime.datetime.now(datetime.UTC)).total_seconds()
    return time.monotonic() + remaining


async def _run_all(names: list[str], start: Callable[[str], Awaitable[None]]) -> None:
    """Run ``start`` for every name; the first failure cancels the rest and is raised."""
    failures: list[Exception] = []

    async def guarded(name: str) -> None:
        try:
            await start(name)
        except Exception as exc:
            failures.append(exc)
            tg.cancel_scope.cancel()

    async with anyio.create_task_group() as tg:
        for name in names:
            tg.start_soon(guarded, name)
    if failures:
        raise failures[0]


# --- the environment ---------------------------------------------------------------------


@sandboxenv(name="trialpool")
class TrialpoolSandboxEnvironment(SandboxEnvironment):
    """One environment of a sample, bound to a SandboxClaim from a warm pool."""

    def __init__(
        self,
        *,
        name: str,
        config: TrialpoolConfig,
        lifecycle: Lifecycle,
        allocation: Allocation,
        core: SandboxCore,
        owner: str,
        sample: object | None,
    ) -> None:
        super().__init__()
        self.name = name
        self.config = config
        self.spec: EnvironmentSpec = config.environments[name]
        self.lifecycle = lifecycle
        self.allocation = allocation
        self.core = core
        self.owner = owner
        #: The Inspect sample that allocated this environment, if any.
        self.sample = sample
        self.workdir = core.settings.workdir
        self.sample_file = "/" + "/".join(_components(SAMPLE_FILE, self.workdir))
        self._reserved = _components(SAMPLE_FILE, self.workdir)

    # --- Inspect's lifecycle ----------------------------------------------------------

    @classmethod
    def config_files(cls) -> list[str]:
        return list(CONFIG_FILES)

    @classmethod
    def config_deserialize(cls, config: dict[str, Any]) -> BaseModel:
        return TrialpoolConfig.model_validate(config)

    @classmethod
    async def task_init(cls, task_name: str, config: SandboxEnvironmentConfigType | None) -> None:
        """Read-only checks of the cluster setup; safe to repeat (12.9)."""
        cfg = resolve_config(config)
        _check_transport(cfg)
        state = _loop_state()
        owner = _owner(cfg)
        state.tasks[owner] += 1
        try:
            access = await state.access(cfg.kube_context)
            api = KubeApi(access)
            for pool in dict.fromkeys(spec.warm_pool for spec in cfg.environments.values()):
                await _check_pool(api, cfg.namespace, pool)
        except BaseException:
            state.tasks[owner] -= 1
            await state.close_if_idle()
            raise

    @classmethod
    async def sample_init(
        cls,
        task_name: str,
        config: SandboxEnvironmentConfigType | None,
        metadata: dict[str, str],
    ) -> dict[str, SandboxEnvironment]:
        cfg = resolve_config(config)
        _check_transport(cfg)
        payloads = sample_payloads(metadata, cfg)
        state = _loop_state()
        state.starting += 1
        try:
            return await cls._init(task_name, cfg, payloads, state)
        finally:
            state.starting -= 1
            await state.close_if_idle()

    @classmethod
    async def _init(
        cls, task_name: str, cfg: TrialpoolConfig, payloads: dict[str, bytes], state: _Loop
    ) -> dict[str, SandboxEnvironment]:
        access = await state.access(cfg.kube_context)
        lifecycle = Lifecycle(KubeApi(access), cfg, task=task_name)
        call_id = ids.new_call_id()
        identities = {name: ids.resolve(name, call_id=call_id) for name in cfg.environments}
        from inspect_ai.log._samples import sample_active

        sample = sample_active()
        owner = _owner(cfg)
        allocations: dict[str, Allocation] = {}
        environments: dict[str, TrialpoolSandboxEnvironment] = {}

        async def start(name: str) -> None:
            async def on_lost(reason: str) -> None:
                # Loss of the holder fences the environment, which retires it (12.5).
                environment = environments.get(name)
                if environment is not None:
                    await environment.core.fence(reason, "holder_lost")

            allocation = await lifecycle.allocate(name, identities[name], on_lost=on_lost)
            allocations[name] = allocation
            environment = cls._open(
                name, cfg, lifecycle, allocation, access, state, owner=owner, sample=sample
            )
            environments[name] = environment
            await environment._first_probe()
            if name in payloads:
                await environment._write_sample(payloads[name])

        try:
            await _run_all(list(cfg.environments), start)
        except BaseException:
            with anyio.CancelScope(shield=True):
                async with anyio.create_task_group() as tg:
                    for allocation in allocations.values():
                        tg.start_soon(lifecycle.rollback, allocation)
            raise
        ordered = ["default"] + [name for name in cfg.environments if name != "default"]
        state.environments.update(environments.values())
        return {name: environments[name] for name in ordered}

    @classmethod
    def _open(
        cls,
        name: str,
        config: TrialpoolConfig,
        lifecycle: Lifecycle,
        allocation: Allocation,
        access: KubeAccess,
        state: _Loop,
        *,
        owner: str,
        sample: object | None,
    ) -> TrialpoolSandboxEnvironment:
        """Build the session core for a verified allocation."""
        binding = allocation.binding
        if binding is None:
            raise InfraError(f"environment {name!r} has no binding", phase="bind", kind="unbound")
        spec = config.environments[name]
        workdir = spec.working_dir or binding.working_dir
        if not workdir:
            raise ConfigurationError(
                f"environment {name!r} has no working directory: set working_dir, or pin "
                f"workingDir on container {binding.container!r} in the SandboxTemplate"
            )

        async def verify() -> None:
            await lifecycle.verify(allocation)

        async def on_fence(kind: str, reason: str) -> None:
            # Unverified containment retires the claim, also without cleanup (7.6).
            await lifecycle.retire(allocation, wait_pod=True)

        core = SandboxCore(
            BoundTransport(_transport(access, config, binding), verify),
            CoreSettings(
                workdir=workdir,
                connect_timeout_s=config.connect_timeout_s,
                file_timeout_s=config.file_timeout_s,
                no_new_privs=spec.no_new_privs,
            ),
            lifetime_deadline=_lifetime_deadline(allocation.shutdown_time),
            limiter=state.limiter(config.exec_concurrency),
            before_header=verify,
            on_fence=on_fence,
        )
        return cls(
            name=name,
            config=config,
            lifecycle=lifecycle,
            allocation=allocation,
            core=core,
            owner=owner,
            sample=sample,
        )

    async def _first_probe(self) -> None:
        """Probe the default user and WORKDIR, then pin the instance (12.6)."""
        user = self.spec.default_user
        try:
            report = await self.core.probe(user, first=True)
        except SandboxUserUnsupportedError as exc:
            raise ConfigurationError(
                f"environment {self.name!r}: default_user {user!r} is not supported: {exc}"
            ) from exc
        try:
            # The chain is read again after the probe, before its instance counts.
            await self.lifecycle.verify(self.allocation)
        except BindingError as exc:
            raise InfraError(
                f"environment {self.name!r}: binding check after the first probe failed: {exc}",
                phase="probe",
                kind=exc.kind,
            ) from exc
        self._check_probe(report)
        binding = self.allocation.binding
        if binding is not None:
            binding.instance = report.instance
        self.core.instance = report.instance

    def _check_probe(self, report: ProbeReport) -> None:
        """The probed identity the isolation profile requires (14.1)."""
        profile = self.config.isolation_profile
        if profile in ("hardened", "setuid") and report.probe.uid == 0:
            raise ConfigurationError(
                f"environment {self.name!r}: default_user {self.spec.default_user!r} runs as "
                f"UID 0, which the {profile} profile does not allow"
            )
        if profile == "hardened" and not report.probe.no_new_privs:
            raise ConfigurationError(
                f"environment {self.name!r}: the default user runs without no_new_privs"
            )

    async def _write_sample(self, data: bytes) -> None:
        """Write the sample's provider data as the default user (11.1)."""
        launcher_dir = _components(posixpath.dirname(self.config.launcher_path), "/")
        if _overlaps(self._reserved[:-1], launcher_dir):
            raise ConfigurationError(
                f"environment {self.name!r}: {self.sample_file} would lie in the launcher "
                f"directory /{'/'.join(launcher_dir)}; set a working_dir to receive sample data"
            )
        try:
            await self.core.write_file(self.sample_file, data, user=self.spec.default_user)
        except TrialpoolError:
            raise
        except (OSError, SandboxUserUnsupportedError) as exc:
            raise InfraError(
                f"environment {self.name!r}: writing {self.sample_file} failed: {exc}",
                phase="inject",
                kind="inject_failed",
            ) from exc

    @classmethod
    async def sample_cleanup(
        cls,
        task_name: str,
        config: SandboxEnvironmentConfigType | None,
        environments: dict[str, SandboxEnvironment],
        interrupted: bool,
    ) -> None:
        """Drain and retire every environment, shielded, also when interrupted (12.9)."""
        state = _loop_state()
        owned = [e for e in environments.values() if isinstance(e, TrialpoolSandboxEnvironment)]
        with anyio.CancelScope(shield=True):
            async with anyio.create_task_group() as tg:
                for environment in owned:
                    tg.start_soon(environment._retire, "the sample has ended")
            state.environments.difference_update(owned)
            await state.close_if_idle()

    async def _drain(self, reason: str) -> None:
        """Stop new work and let open sessions end; cancel what is left (12.5)."""
        self.core.close(reason)
        with anyio.move_on_after(DRAIN_S):
            await self.core.drain()
        if self.core.active_sessions:
            # Sessions still open lose their outcome, which fences and retires (7.6).
            await self.core.fence(
                f"{self.core.active_sessions} sessions were still open at sample cleanup",
                "cleanup",
            )

    async def _retire(self, reason: str) -> None:
        try:
            await self._drain(reason)
            await self.lifecycle.retire(self.allocation)
        except Exception:
            log.exception("cleaning up trialpool environment %r failed", self.name)

    async def _retain(self) -> None:
        try:
            await self._drain("retained with cleanup disabled")
            await self.lifecycle.retire(self.allocation, cleanup=False)
        except Exception:
            log.exception("retaining trialpool environment %r failed", self.name)
            return
        binding = self.allocation.binding
        if binding is not None and self.allocation.finished == "retained":
            log.warning(
                "trialpool environment %r retained until %s: claim %s, pod %s, namespace %s",
                self.name,
                self.allocation.shutdown_time,
                binding.claim_name,
                binding.pod_name,
                self.config.namespace,
            )

    @classmethod
    async def task_cleanup(
        cls, task_name: str, config: SandboxEnvironmentConfigType | None, cleanup: bool
    ) -> None:
        """Handle this process's leftover environments of ``config`` (12.9).

        Inspect calls this once per configuration and run, with the task name
        ``"shutdown"``. Environments count as this invocation's only when no
        other ``task_init`` of the same configuration is still open here, and
        only once their sample is over and no session is open.
        """
        cfg = resolve_config(config)
        state = _loop_state()
        owner = _owner(cfg)
        if state.tasks[owner] > 0:
            state.tasks[owner] -= 1
        leftovers = [e for e in state.environments if e.owner == owner]
        if state.tasks[owner] > 0:
            if leftovers:
                log.info(
                    "leaving %d trialpool environments to their samples: another run with the "
                    "same configuration is active",
                    len(leftovers),
                )
            return
        idle = [e for e in leftovers if not e._sample_running() and not e.core.active_sessions]
        for environment in set(leftovers) - set(idle):
            log.info("trialpool environment %r is still in use; leaving it", environment.name)
        with anyio.CancelScope(shield=True):
            async with anyio.create_task_group() as tg:
                for environment in idle:
                    if cleanup:
                        tg.start_soon(environment._retire, "the task has ended")
                    else:
                        tg.start_soon(environment._retain)
            state.environments.difference_update(idle)
            await state.close_if_idle()

    def _sample_running(self) -> bool:
        from inspect_ai.log._samples import active_samples

        return self.sample is not None and any(
            active is self.sample and active.completed is None for active in active_samples()
        )

    @classmethod
    async def cli_cleanup(cls, id: str | None) -> None:
        """``inspect sandbox cleanup trialpool [ID]`` (12.7).

        Uses the current kubeconfig context and its namespace. ``ID`` limits
        the pass to one verified claim's holder generation; without it, every
        managed claim and holder Lease in the namespace is considered. A live
        holder is never overridden: that takes ``trialpool gc --force``.
        """
        code = await collect("inspect sandbox cleanup trialpool", claim=id)
        if code:
            raise SystemExit(code)

    # --- operations ----------------------------------------------------------------------

    def _user(self, user: str | None) -> str | None:
        return self.spec.default_user if user is None else user

    async def exec(
        self,
        cmd: list[str],
        input: str | bytes | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        timeout: int | None = None,  # noqa: ASYNC109 - fixed by Inspect's contract
        timeout_retry: bool = True,
        concurrency: bool = True,
    ) -> ExecResult[str]:
        # Every session counts against the process limiter, so ``concurrency``
        # has nothing left to select (7.8).
        return await self.core.exec(
            cmd,
            input=input,
            cwd=cwd,
            env=env,
            user=self._user(user),
            timeout=timeout,
            timeout_retry=timeout_retry,
        )

    async def write_file(
        self, file: str, contents: str | bytes, *, user: str | None = None
    ) -> None:
        target = _components(file, self.workdir)
        if self._reserved[: len(target)] == target:
            # The provider's sample data path and its ancestors (11.1).
            raise PermissionError(
                errno.EACCES, f"reserved for trialpool's sample data ({self.sample_file})", file
            )
        await self.core.write_file(file, contents, user=self._user(user))

    @overload
    async def read_file(
        self, file: str, text: Literal[True] = True, *, user: str | None = None
    ) -> str: ...

    @overload
    async def read_file(
        self, file: str, text: Literal[False], *, user: str | None = None
    ) -> bytes: ...

    async def read_file(
        self, file: str, text: bool = True, *, user: str | None = None
    ) -> str | bytes:
        return await self.core.read_file(file, text=text, user=self._user(user))

    async def connection(self, *, user: str | None = None) -> SandboxConnection:
        # Inspect skips NotImplementedError when it lists connections.
        raise NotImplementedError("trialpool connect is not available yet")


# --- checks -------------------------------------------------------------------------------


def _transport(access: KubeAccess, config: TrialpoolConfig, binding: Binding) -> Transport:
    """The transport to the bound container (section 3)."""
    return PodExecTransport(
        access,
        namespace=config.namespace,
        pod=binding.pod_name,
        container=binding.container,
        launcher_path=config.launcher_path,
    )


def _check_transport(config: TrialpoolConfig) -> None:
    if config.transport != "pod-exec":
        raise ConfigurationError(f"the {config.transport} transport is not available yet")


async def _check_pool(api: KubeApi, namespace: str, pool: str) -> None:
    try:
        await api.get(path(WARM_POOLS, namespace, pool))
    except ApiError as exc:
        if exc.transient:
            raise InfraError(
                f"cannot read SandboxWarmPool {namespace}/{pool}: {exc}",
                phase="claim",
                kind="api_unavailable",
            ) from exc
        if exc.not_found:
            raise ConfigurationError(f"SandboxWarmPool {namespace}/{pool} does not exist") from exc
        raise ConfigurationError(f"cannot read SandboxWarmPool {namespace}/{pool}: {exc}") from exc
    except ApiUnavailable as exc:
        if exc.permanent:
            raise ConfigurationError(
                f"cannot read SandboxWarmPool {namespace}/{pool}: {exc}"
            ) from exc
        raise InfraError(
            f"cannot read SandboxWarmPool {namespace}/{pool}: {exc}",
            phase="claim",
            kind="api_unavailable",
        ) from exc
