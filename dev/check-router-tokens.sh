#!/bin/sh
# Check the driver's scoped router tokens (tests/vectors/router_scoped_token.json)
# against the pinned agent-sandbox router's own authorizer, v1.0.13, with the
# pinned Go image (DESIGN.md, 10.2). The module checksum comes from go.sum.
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
image=${GO_IMAGE:-golang:1.27-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34}

exec docker run --rm \
  -v "$root/dev/router-oracle":/src:ro \
  -v "$root/tests/vectors":/vectors:ro \
  -v trialpool-gomod:/go/pkg/mod \
  -v trialpool-gocache:/root/.cache/go-build \
  -e GOFLAGS="-buildvcs=false -mod=readonly" \
  -w /src \
  "$image" \
  sh -euc '
    unformatted=$(gofmt -l .)
    if [ -n "$unformatted" ]; then echo "gofmt needed: $unformatted" >&2; exit 1; fi
    go vet . && go run . /vectors/router_scoped_token.json
  '
