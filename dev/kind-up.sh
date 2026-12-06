#!/bin/sh
# Create (or reuse) the kind cluster for the end-to-end tests: Kubernetes with
# the agent-sandbox controller and extensions v1.0.13, the launcher installer
# image and the e2e test images. Every input is pinned by digest or checksum.
#
#   dev/kind-up.sh                                # current Docker context
#   DOCKER_CONTEXT=colima-trialpool dev/kind-up.sh
#
# The cluster gets its own kubeconfig file, printed at the end, so the user's
# kubeconfig is left alone. Its context is kind-$KIND_CLUSTER.
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
name=${KIND_CLUSTER:-trialpool-e2e}
context=kind-$name
kubeconfig=${TRIALPOOL_E2E_KUBECONFIG:-${XDG_CACHE_HOME:-$HOME/.cache}/trialpool/$context.kubeconfig}
mkdir -p "$(dirname "$kubeconfig")"
node_image=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
manifest_url=https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.13/sandbox-with-extensions.yaml
manifest_sha256=3d474efa7e5b5dae38e912d72ee1da9168ca5accf4c4dd3b029de320c48d7a25
controller_tag=registry.k8s.io/agent-sandbox/agent-sandbox-controller:v1.0.13
controller_image=$controller_tag@sha256:28496b7eae1e878f19e66e268906da2b1d029701ef684ac3bd6514f124a3715d
# Upstream Inspect's self-check images (tests/contract/docker_launcher.py).
debian=python:3.12-bookworm@sha256:d1f53c761efb83cc3c238a8ee02e85384c7482f2b282fcbc817e5a38e3d55cd7
alpine=alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
pause=registry.k8s.io/pause:3.10@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi |
    cut -d' ' -f1
}

# Under $HOME, so a VM-backed Docker host (Colima) can mount it for the build.
cache=${XDG_CACHE_HOME:-$HOME/.cache}/trialpool
mkdir -p "$cache"
work=$(mktemp -d "$cache/kind-up.XXXXXX")
trap 'rm -rf "$work"' EXIT

if ! kind get clusters 2>/dev/null | grep -qx "$name"; then
  kind create cluster --name "$name" --image "$node_image" --kubeconfig "$kubeconfig" --wait 180s
fi
kind export kubeconfig --name "$name" --kubeconfig "$kubeconfig" >/dev/null 2>&1
k() { kubectl --kubeconfig "$kubeconfig" --context "$context" "$@"; }

# The controller release manifest, checked, with the image pinned by digest.
curl -fsSL "$manifest_url" -o "$work/agent-sandbox.yaml"
got=$(sha256 "$work/agent-sandbox.yaml")
if [ "$got" != "$manifest_sha256" ]; then
  echo "agent-sandbox manifest checksum mismatch: $got" >&2
  exit 1
fi
grep -q "image: $controller_tag\$" "$work/agent-sandbox.yaml"
sed "s|image: $controller_tag\$|image: $controller_image|" "$work/agent-sandbox.yaml" >"$work/pinned.yaml"
k apply --server-side --force-conflicts -f "$work/pinned.yaml" >/dev/null
k -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=180s

# The launcher installer image, for the node's architecture. TARGETARCH is
# passed explicitly because the legacy builder does not set it.
case $(docker info --format '{{.Architecture}}') in
  aarch64 | arm64) arch=arm64 ;;
  x86_64 | amd64) arch=amd64 ;;
  *) echo "unsupported Docker host architecture" >&2; exit 1 ;;
esac
OUT_DIR="$work/dist" "$root/dev/launcher-build.sh" >/dev/null
docker build -q --build-arg TARGETARCH="$arch" -t trialpool-launcher:e2e \
  -f "$root/deploy/launcher/Dockerfile" "$work/dist" >/dev/null

# Test images: upstream's accounts on the pinned bases.
printf 'FROM %s\nRUN useradd --create-home --uid 1111 nonroot\n' "$debian" |
  docker build -q -t trialpool-e2e-debian:e2e - >/dev/null
printf 'FROM %s\nRUN adduser -u 1111 --disabled-password nonroot\n' "$alpine" |
  docker build -q -t trialpool-e2e-alpine:e2e - >/dev/null
for image in trialpool-launcher:e2e trialpool-e2e-debian:e2e trialpool-e2e-alpine:e2e; do
  kind load docker-image --name "$name" "$image" >/dev/null
done
# A multi-platform image cannot go through `kind load`; the node pulls it.
docker exec "$name-control-plane" crictl pull "$pause" >/dev/null
echo "kind cluster $name ready: TRIALPOOL_E2E_KUBECONFIG=$kubeconfig (context $context)"
