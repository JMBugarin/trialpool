#!/bin/sh
# Run the launcher's unit and Linux integration tests as root in a throwaway
# container. The whole repository is mounted read-only, because the codec tests
# read the shared TPL/1 vectors in tests/vectors. Extra arguments go to
# `go test` (for example -run TestExec).
#
#   dev/launcher-itest.sh                     # host Docker
#   DOCKER_CONTEXT=colima dev/launcher-itest.sh
#   TRIALPOOL_ITEST_RACE=1 dev/launcher-itest.sh   # race-enabled launcher
#   DOCKER_RUNTIME=runsc dev/launcher-itest.sh       # under gVisor
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
# Go 1.27.4, pinned by its multi-architecture index digest.
image=${GO_IMAGE:-golang:1.27-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34}
race=${TRIALPOOL_ITEST_RACE:-0}
runtime=${DOCKER_RUNTIME:+--runtime=$DOCKER_RUNTIME}

# shellcheck disable=SC2086 # $runtime is empty or one word
exec docker run --rm $runtime \
  -v "$root":/src:ro \
  -v trialpool-gomod:/go/pkg/mod \
  -v trialpool-gocache:/root/.cache/go-build \
  -e TRIALPOOL_LAUNCHER_ITEST=1 \
  -e TRIALPOOL_ITEST_RACE="$race" \
  -e GOFLAGS=-buildvcs=false \
  -w /src/launcher \
  "$image" \
  sh -c 'go vet ./... && go test -count=1 "$@" ./...' sh "$@"
