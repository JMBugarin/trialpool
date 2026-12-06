"""Launcher wiring for pod templates (DESIGN.md, sections 4 and 6)."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from trialpool.errors import ConfigurationError
from trialpool.template import escape_kubelet, wire_pod_spec

INSTALLER = "example.test/launcher@sha256:" + "0" * 64


def base() -> dict[str, Any]:
    return {
        "containers": [
            {"name": "sidecar", "image": "busybox"},
            {
                "name": "task",
                "image": "debian",
                "args": ["ignored"],
                "env": [{"name": "A", "value": "1"}],
                "volumeMounts": [{"name": "data", "mountPath": "/data"}],
            },
        ],
        "volumes": [{"name": "data", "emptyDir": {}}],
    }


def wire(spec: dict[str, Any] | None = None, **kw: Any) -> dict[str, Any]:
    args: dict[str, Any] = {
        "container": "task",
        "installer_image": INSTALLER,
        "entrypoint": [],
        "working_dir": "/",
    }
    args.update(kw)
    return wire_pod_spec(base() if spec is None else spec, **args)


def task(spec: dict[str, Any]) -> dict[str, Any]:
    (c,) = [c for c in spec["containers"] if c["name"] == "task"]
    assert isinstance(c, dict)
    return c


def test_wiring() -> None:
    original = base()
    spec = wire(original, entrypoint=["/usr/bin/app", "--port", "8080"], working_dir="/srv")
    assert original == base()  # the input is not modified

    assert spec["restartPolicy"] == "Never"
    (install,) = spec["initContainers"]
    assert install == {
        "name": "trialpool-install",
        "image": INSTALLER,
        "command": ["/launcher", "install", "/.trialpool/launcher"],
        "volumeMounts": [{"name": "trialpool-launcher", "mountPath": "/.trialpool"}],
        "securityContext": {"runAsUser": 0, "runAsGroup": 0},
    }
    volumes = {v["name"]: v for v in spec["volumes"]}
    assert volumes["trialpool-launcher"] == {
        "name": "trialpool-launcher",
        "emptyDir": {"sizeLimit": "64Mi"},
    }
    assert volumes["trialpool-meta"]["downwardAPI"] == {
        "defaultMode": 0o444,
        "items": [{"path": "uid", "fieldRef": {"fieldPath": "metadata.uid"}}],
    }
    t = task(spec)
    assert t["command"] == ["/.trialpool/launcher", "boot", "--", "/usr/bin/app", "--port", "8080"]
    assert "args" not in t
    assert t["workingDir"] == "/srv"
    assert t["env"] == [
        {"name": "A", "value": "1"},
        {"name": "TRIALPOOL_CONTAINER_NAME", "value": "task"},
        {"name": "TRIALPOOL_POD_UID_FILE", "value": "/.trialpool-meta/uid"},
        {"name": "TRIALPOOL_INSTANCE_DIR", "value": "/.trialpool-instance"},
        # Empty, so an inherited value cannot add a group.
        {"name": "TRIALPOOL_EXTRA_GIDS", "value": ""},
    ]
    assert t["volumeMounts"][1:] == [
        {"name": "trialpool-launcher", "mountPath": "/.trialpool", "readOnly": True},
        {"name": "trialpool-meta", "mountPath": "/.trialpool-meta", "readOnly": True},
    ]
    sidecar = spec["containers"][0]
    assert sidecar == {"name": "sidecar", "image": "busybox"}


def test_empty_entrypoint_keeps_boot_resident() -> None:
    assert task(wire())["command"] == ["/.trialpool/launcher", "boot", "--"]


def test_custom_launcher_path() -> None:
    spec = wire(launcher_path="/opt/tp/bin/launcher")
    assert spec["initContainers"][0]["command"] == ["/launcher", "install", "/opt/tp/bin/launcher"]
    assert task(spec)["volumeMounts"][1]["mountPath"] == "/opt/tp/bin"
    assert task(spec)["command"][0] == "/opt/tp/bin/launcher"


def test_launcher_path_survives_kubelet_expansion() -> None:
    # kubelet expands $(VAR) and $$ in command and args, not in mount paths.
    spec = wire(launcher_path="/opt/tp-$(HOME)-$$/launcher")
    install = spec["initContainers"][0]["command"]
    assert install == ["/launcher", "install", "/opt/tp-$$(HOME)-$$$$/launcher"]
    assert task(spec)["command"][0] == "/opt/tp-$$(HOME)-$$$$/launcher"
    assert task(spec)["volumeMounts"][1]["mountPath"] == "/opt/tp-$(HOME)-$$"
    assert spec["initContainers"][0]["volumeMounts"][0]["mountPath"] == "/opt/tp-$(HOME)-$$"


@pytest.mark.parametrize(
    ("arg", "escaped"),
    [("$(HOME)", "$$(HOME)"), ("$$(X)", "$$$$(X)"), ("a$b", "a$$b"), ("plain", "plain")],
)
def test_kubelet_expansion_is_escaped(arg: str, escaped: str) -> None:
    assert escape_kubelet(arg) == escaped
    assert task(wire(entrypoint=[arg]))["command"][3] == escaped


def test_pod_groups_reach_the_launcher() -> None:
    spec = base()
    spec["securityContext"] = {"supplementalGroups": [3000, 2000, 3000], "fsGroup": 1500}
    env = task(wire(spec))["env"]
    assert {"name": "TRIALPOOL_EXTRA_GIDS", "value": "1500,2000,3000"} in env


def _with(**changes: Any) -> dict[str, Any]:
    spec = base()
    for key, value in changes.items():
        if key == "task":
            task(spec).update(value)
        else:
            spec[key] = value
    return spec


@pytest.mark.parametrize(
    ("spec", "kw", "match"),
    [
        (_with(restartPolicy="Always"), {}, "restartPolicy must be Never"),
        (_with(task={"restartPolicy": "Always"}), {}, "its own restartPolicy"),
        (base(), {"container": "missing"}, "no single container"),
        (base(), {"container": "Task"}, "not a DNS label"),
        (_with(volumes=[{"name": "trialpool-meta"}]), {}, "already has a volume"),
        (_with(initContainers=[{"name": "trialpool-install"}]), {}, "already has"),
        (
            _with(task={"volumeMounts": [{"name": "x", "mountPath": "/.trialpool/sub"}]}),
            {},
            "mounts",
        ),
        (
            _with(task={"volumeMounts": [{"name": "x", "mountPath": "/.trialpool-meta"}]}),
            {},
            "mounts",
        ),
        (_with(task={"env": [{"name": "TRIALPOOL_EXTRA_GIDS", "value": "1"}]}), {}, "already sets"),
        (_with(securityContext={"supplementalGroups": [-1]}), {}, "not a valid group"),
        (_with(securityContext={"fsGroup": True}), {}, "not a valid group"),
        (base(), {"launcher_path": "/launcher"}, "its own directory"),
        (base(), {"launcher_path": "/.trialpool-meta/launcher"}, "its own directory"),
        (base(), {"launcher_path": "/a//launcher"}, "clean absolute"),
        (base(), {"launcher_path": "relative/launcher"}, "clean absolute"),
        (base(), {"working_dir": "/srv/"}, "clean absolute"),
        (base(), {"working_dir": "srv"}, "clean absolute"),
        (base(), {"entrypoint": ["a\0b"]}, "NUL"),
    ],
)
def test_rejections(spec: dict[str, Any], kw: dict[str, Any], match: str) -> None:
    before = copy.deepcopy(spec)
    with pytest.raises(ConfigurationError, match=match):
        wire(spec, **kw)
    assert spec == before
