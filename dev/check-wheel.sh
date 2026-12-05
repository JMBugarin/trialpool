#!/usr/bin/env bash
# Install a built wheel into a fresh environment outside the checkout and
# verify that Inspect finds the provider and the console script runs.
#
# Usage: dev/check-wheel.sh <wheel> [python-version]
set -euo pipefail

wheel="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
python="${2:-3.12}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cd "$work"
uv venv --quiet --python "$python" venv
uv pip install --quiet --python venv/bin/python "$wheel"

venv/bin/python - <<'PY'
from importlib.metadata import entry_points, files, version

import trialpool
from inspect_ai._util.entrypoints import ensure_entry_points
from inspect_ai.util._sandbox.registry import registry_find_sandboxenv

assert trialpool.__file__ is not None and "site-packages" in trialpool.__file__, trialpool.__file__
eps = {ep.name: ep.value for ep in entry_points(group="inspect_ai")}
assert eps.get("trialpool") == "trialpool._registry", eps
ensure_entry_points()
env = registry_find_sandboxenv("trialpool")
assert env.__name__ == "TrialpoolSandboxEnvironment", env
shipped = {str(f) for f in files("trialpool") or []}
assert "trialpool/py.typed" in shipped, "py.typed missing"
assert not any(f.startswith("tests/") for f in shipped), "tests shipped in the wheel"
assert any(f.endswith("licenses/LICENSE") for f in shipped), "LICENSE missing"
print("wheel ok:", version("trialpool"))
PY

set +e
venv/bin/trialpool gc --run-id check >/dev/null 2>&1
status=$?
set -e
if [ "$status" -ne 2 ]; then
  echo "console script: expected exit 2 (not implemented), got $status" >&2
  exit 1
fi
venv/bin/trialpool --version
