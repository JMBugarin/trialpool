"""Launcher wiring for a SandboxTemplate's pod template (DESIGN.md, sections 4 and 6).

``wire_pod_spec`` adds what both transports rely on to a pod spec:

* an ``emptyDir`` (64 MiB) at the launcher directory, filled by an init
  container that runs ``launcher install <launcher_path>`` from the installer
  image and mounted read-only in the task container;
* a Downward API volume with the Pod UID at ``/.trialpool-meta/uid``;
* the task container's startup ``[launcher_path, "boot", "--", ...entrypoint]``
  (``boot`` stays resident as the container's init when the entrypoint is empty);
* an explicit working directory and the deployment settings;
* ``restartPolicy: Never``.

The entrypoint and working directory come from the image's OCI config,
resolved when the template is rendered; they are preserved byte for byte, so
kubelet's ``$(VAR)`` expansion is escaped.
"""

from __future__ import annotations

import copy
import posixpath
import re
from collections.abc import Sequence
from typing import Any

from trialpool.errors import ConfigurationError

LAUNCHER_VOLUME = "trialpool-launcher"
META_VOLUME = "trialpool-meta"
META_DIR = "/.trialpool-meta"
INSTALL_CONTAINER = "trialpool-install"
LAUNCHER_SIZE = "64Mi"
#: The launcher's instance directory (launcher/internal/config).
INSTANCE_DIR = "/.trialpool-instance"

_DNS_LABEL = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")
_RESERVED_ENV = (
    "TRIALPOOL_CONTAINER_NAME",
    "TRIALPOOL_POD_UID_FILE",
    "TRIALPOOL_INSTANCE_DIR",
    "TRIALPOOL_EXTRA_GIDS",
)


def escape_kubelet(arg: str) -> str:
    """Escape kubelet's ``$(VAR)`` expansion so ``arg`` reaches the process unchanged."""
    return arg.replace("$", "$$")


def _clean_absolute(path: str, what: str) -> str:
    if not path.startswith("/") or "\0" in path or posixpath.normpath(path) != path or path == "/":
        raise ConfigurationError(f"{what} must be a clean absolute path below /: {path!r}")
    return path


def _pod_gids(spec: dict[str, Any]) -> list[int]:
    security = spec.get("securityContext") or {}
    gids = list(security.get("supplementalGroups") or [])
    if security.get("fsGroup") is not None:
        gids.append(security["fsGroup"])
    for gid in gids:
        if not isinstance(gid, int) or isinstance(gid, bool) or not 0 <= gid < 2**32 - 1:
            raise ConfigurationError(f"pod group {gid!r} is not a valid group ID")
    return sorted(set(gids))


def wire_pod_spec(
    spec: dict[str, Any],
    *,
    container: str,
    installer_image: str,
    entrypoint: Sequence[str],
    working_dir: str,
    launcher_path: str = "/.trialpool/launcher",
) -> dict[str, Any]:
    """Return a copy of ``spec`` with the launcher wiring for ``container``.

    ``entrypoint`` is the image's resolved entrypoint and arguments; empty
    keeps ``boot`` resident as the container's init.
    """
    if not _DNS_LABEL.fullmatch(container):
        raise ConfigurationError(f"container {container!r} is not a DNS label")
    _clean_absolute(launcher_path, "launcher_path")
    if working_dir != "/":
        _clean_absolute(working_dir, "working_dir")
    if any("\0" in arg for arg in entrypoint):
        raise ConfigurationError("the entrypoint contains a NUL byte")
    launcher_dir = posixpath.dirname(launcher_path)
    if launcher_dir == "/" or launcher_dir == META_DIR:
        raise ConfigurationError(f"launcher_path {launcher_path!r} needs its own directory")

    out = copy.deepcopy(spec)
    policy = out.setdefault("restartPolicy", "Never")
    if policy != "Never":
        raise ConfigurationError(f"restartPolicy must be Never, not {policy!r}")

    containers = out.get("containers") or []
    matches = [c for c in containers if c.get("name") == container]
    if len(matches) != 1:
        raise ConfigurationError(f"the pod template has no single container named {container!r}")
    task = matches[0]
    if "restartPolicy" in task:
        raise ConfigurationError("the task container must not set its own restartPolicy")

    volumes = out.setdefault("volumes", [])
    taken = {v.get("name") for v in volumes}
    for name in (LAUNCHER_VOLUME, META_VOLUME):
        if name in taken:
            raise ConfigurationError(f"the pod template already has a volume named {name!r}")
    init = out.setdefault("initContainers", [])
    if any(c.get("name") == INSTALL_CONTAINER for c in init):
        raise ConfigurationError(f"the pod template already has {INSTALL_CONTAINER!r}")
    mounts = task.setdefault("volumeMounts", [])
    for mount in mounts:
        path = mount.get("mountPath", "")
        for reserved in (launcher_dir, META_DIR):
            if path == reserved or path.startswith(reserved + "/"):
                raise ConfigurationError(f"the task container already mounts {path!r}")
    env = task.setdefault("env", [])
    clash = sorted({e.get("name") for e in env} & set(_RESERVED_ENV))
    if clash:
        raise ConfigurationError(f"the task container already sets {', '.join(clash)}")

    volumes.append({"name": LAUNCHER_VOLUME, "emptyDir": {"sizeLimit": LAUNCHER_SIZE}})
    volumes.append(
        {
            "name": META_VOLUME,
            "downwardAPI": {
                "defaultMode": 0o444,
                "items": [{"path": "uid", "fieldRef": {"fieldPath": "metadata.uid"}}],
            },
        }
    )
    init.insert(
        0,
        {
            "name": INSTALL_CONTAINER,
            "image": installer_image,
            "command": ["/launcher", "install", escape_kubelet(launcher_path)],
            "volumeMounts": [{"name": LAUNCHER_VOLUME, "mountPath": launcher_dir}],
            "securityContext": {"runAsUser": 0, "runAsGroup": 0},
        },
    )
    mounts.append({"name": LAUNCHER_VOLUME, "mountPath": launcher_dir, "readOnly": True})
    mounts.append({"name": META_VOLUME, "mountPath": META_DIR, "readOnly": True})
    # Every launcher setting is explicit, so neither the image's environment
    # nor envFrom can supply one (explicit env takes precedence over both).
    env.append({"name": "TRIALPOOL_CONTAINER_NAME", "value": container})
    env.append({"name": "TRIALPOOL_POD_UID_FILE", "value": f"{META_DIR}/uid"})
    env.append({"name": "TRIALPOOL_INSTANCE_DIR", "value": INSTANCE_DIR})
    env.append({"name": "TRIALPOOL_EXTRA_GIDS", "value": ",".join(map(str, _pod_gids(out)))})

    # kubelet expands $(VAR) in command and args, so every element is
    # escaped; the exec API and volume mounts use the literal path.
    task["command"] = [
        escape_kubelet(launcher_path),
        "boot",
        "--",
        *(escape_kubelet(a) for a in entrypoint),
    ]
    task.pop("args", None)
    task["workingDir"] = working_dir
    return out
