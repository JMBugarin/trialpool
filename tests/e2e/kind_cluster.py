"""Sandboxes on the kind cluster made by ``dev/kind-up.sh`` (DESIGN.md, section 17).

A ``Sandbox`` object is created directly from a pod template with the
launcher wiring, and the session core reaches its task container through the
pod-exec transport. Claims, warm pools and the provider build on the same
pieces.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
import uuid
from dataclasses import dataclass
from typing import Any

import anyio

from tests.contract.docker_launcher import ContractSandbox
from trialpool.core import CoreSettings, SandboxCore
from trialpool.kube import KubeAccess
from trialpool.template import wire_pod_spec
from trialpool.transport.podexec import PodExecTransport

NAMESPACE = os.environ.get("TRIALPOOL_E2E_NAMESPACE", "default")
INSTALLER = "trialpool-launcher:e2e"
DEBIAN = "trialpool-e2e-debian:e2e"
ALPINE = "trialpool-e2e-alpine:e2e"
PAUSE = (
    "registry.k8s.io/pause:3.10"
    "@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"
)
CONTAINER = "task"
#: Sandboxes made by this pytest process; cleanup selects only these, so
#: concurrent runs against one cluster leave each other alone.
RUN_LABEL = ("trialpool-e2e-run", uuid.uuid4().hex)


def kubeconfig() -> str:
    path = os.environ.get("TRIALPOOL_E2E_KUBECONFIG")
    if not path:
        raise RuntimeError("set TRIALPOOL_E2E_KUBECONFIG (printed by dev/kind-up.sh)")
    return path


def kubectl(*args: str, input: str | None = None, check: bool = True) -> str:
    exe = shutil.which("kubectl")
    if exe is None:
        raise RuntimeError("kubectl is not installed")
    proc = subprocess.run(  # noqa: S603 - fixed program, test-controlled arguments
        [exe, "--kubeconfig", kubeconfig(), "-n", NAMESPACE, *args],
        input=input,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args[:2])} failed: {proc.stderr.strip()}")
    return proc.stdout


@dataclass
class KindSandbox:
    """A ``Sandbox`` whose pod runs ``launcher boot`` as the task container's PID 1."""

    name: str

    @classmethod
    def create(
        cls,
        image: str,
        *,
        security_context: dict[str, Any] | None = None,
        container_security: dict[str, Any] | None = None,
        entrypoint: list[str] | None = None,
    ) -> KindSandbox:
        name = f"tp-e2e-{uuid.uuid4().hex[:10]}"
        task: dict[str, Any] = {"name": CONTAINER, "image": image}
        if not image.startswith("registry.k8s.io/"):
            task["imagePullPolicy"] = "Never"
        if container_security:
            task["securityContext"] = container_security
        spec: dict[str, Any] = {"containers": [task], "terminationGracePeriodSeconds": 1}
        if security_context:
            spec["securityContext"] = security_context
        spec = wire_pod_spec(
            spec,
            container=CONTAINER,
            installer_image=INSTALLER,
            entrypoint=entrypoint or [],
            working_dir="/",
        )
        spec["initContainers"][0]["imagePullPolicy"] = "Never"
        sandbox = {
            "apiVersion": "agents.x-k8s.io/v1beta1",
            "kind": "Sandbox",
            "metadata": {
                "name": name,
                "labels": {"trialpool-e2e": "1", RUN_LABEL[0]: RUN_LABEL[1]},
            },
            "spec": {"podTemplate": {"spec": spec}},
        }
        kubectl("apply", "-f", "-", input=json.dumps(sandbox))
        box = cls(name)
        box.wait_running()
        return box

    def pod(self) -> dict[str, Any]:
        pod: dict[str, Any] = json.loads(kubectl("get", "pod", self.name, "-o", "json"))
        return pod

    def wait_running(self, timeout: float = 180) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            out = kubectl("get", "pod", self.name, "-o", "json", check=False)
            if out:
                status = json.loads(out).get("status", {})
                for c in status.get("containerStatuses") or []:
                    if c.get("name") != CONTAINER:
                        continue
                    if "running" in (c.get("state") or {}):
                        return
                    if "terminated" in (c.get("state") or {}):
                        raise RuntimeError(f"{self.name}: task container ended: {c['state']}")
            time.sleep(0.5)
        raise TimeoutError(f"{self.name}: task container not running after {timeout} s")

    def delete(self) -> None:
        kubectl("delete", "sandbox", self.name, "--wait=false", "--ignore-not-found", check=False)


async def open_sandbox(
    box: KindSandbox,
    kube: KubeAccess,
    *,
    default_user: str | None,
    workdir: str,
    lifetime_s: float = 3600,
) -> ContractSandbox:
    """Bind a sandbox to the pod with the initial probe (DESIGN.md, 12.6)."""
    fenced: list[tuple[str, str]] = []

    async def on_fence(kind: str, reason: str) -> None:
        fenced.append((kind, reason))

    transport = PodExecTransport(
        kube,
        namespace=NAMESPACE,
        pod=box.name,
        container=CONTAINER,
        launcher_path="/.trialpool/launcher",
    )
    core = SandboxCore(
        transport,
        CoreSettings(workdir=workdir, connect_timeout_s=30),
        lifetime_deadline=time.monotonic() + lifetime_s,
        limiter=anyio.Semaphore(64),
        on_fence=on_fence,
    )
    core.fence_log = fenced  # type: ignore[attr-defined]
    report = await core.probe(default_user, first=True)
    core.instance = report.instance
    return ContractSandbox(core, default_user)
