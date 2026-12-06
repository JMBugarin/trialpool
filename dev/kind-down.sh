#!/bin/sh
# Delete the end-to-end kind cluster created by dev/kind-up.sh.
set -eu
name=${KIND_CLUSTER:-trialpool-e2e}
kubeconfig=${TRIALPOOL_E2E_KUBECONFIG:-${XDG_CACHE_HOME:-$HOME/.cache}/trialpool/kind-$name.kubeconfig}
kind delete cluster --name "$name" --kubeconfig "$kubeconfig"
