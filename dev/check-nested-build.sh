#!/usr/bin/env bash
# Build the package the way agent-sandbox would ship it: copied to
# clients/integrations/inspect/ inside a tagged repository, with
# setuptools_scm reading the version from the repository root
# (root = "../../.."). Then install and verify the wheel like check-wheel.sh.
#
# Usage: dev/check-nested-build.sh [python-version]
set -euo pipefail

here="$(cd "$(dirname "$0")/.." && pwd)"
python="${1:-3.12}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

repo="$work/agent-sandbox"
dest="$repo/clients/integrations/inspect"
mkdir -p "$dest"
git -C "$here" ls-files -z | (cd "$here" && xargs -0 tar -cf - --exclude='.github' --exclude='.github/*') \
  | tar -xf - -C "$dest"
rm -rf "$dest/.github"

python3 - "$dest/pyproject.toml" <<'PY'
import re, sys
path = sys.argv[1]
text = open(path, encoding="utf-8").read()
new, n = re.subn(r"(?m)^\[tool\.setuptools_scm\]\n", '[tool.setuptools_scm]\nroot = "../../.."\n', text)
assert n == 1, "no [tool.setuptools_scm] table"
open(path, "w", encoding="utf-8").write(new)
PY

git -C "$repo" init --quiet
git -C "$repo" -c user.name=ci -c user.email=ci@localhost add -A
git -C "$repo" -c user.name=ci -c user.email=ci@localhost commit --quiet -m nested
git -C "$repo" tag v9.8.7

(cd "$dest" && uv build --quiet --wheel --out-dir "$work/dist" .)
wheel="$(ls "$work"/dist/*.whl)"
case "$wheel" in
  *-9.8.7-*) ;;
  *) echo "nested build took its version from the wrong root: $wheel" >&2; exit 1 ;;
esac
"$here/dev/check-wheel.sh" "$wheel" "$python"
