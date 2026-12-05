#!/bin/sh
# Check formatting and build the static launcher for linux/amd64 and
# linux/arm64 into dist/ (or $OUT_DIR), with SHA-256 sums.
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
image=${GO_IMAGE:-golang:1.27-bookworm}
out=${OUT_DIR:-$root/dist}
version=${LAUNCHER_VERSION:-dev}
mkdir -p "$out"

exec docker run --rm \
  -v "$root/launcher":/src:ro \
  -v "$out":/out \
  -v trialpool-gomod:/go/pkg/mod \
  -v trialpool-gocache:/root/.cache/go-build \
  -e GOFLAGS=-buildvcs=false \
  -e VERSION="$version" \
  -w /src \
  "$image" \
  sh -euc '
    unformatted=$(gofmt -l .)
    if [ -n "$unformatted" ]; then echo "gofmt needed: $unformatted" >&2; exit 1; fi
    for arch in amd64 arm64; do
      CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath \
        -ldflags "-s -w -X main.version=$VERSION" -o /out/launcher-linux-$arch ./cmd/launcher
    done
    cd /out && sha256sum launcher-linux-amd64 launcher-linux-arm64 > launcher.sha256 && cat launcher.sha256
  '
