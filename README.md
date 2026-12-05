# Trialpool

> **Status: pre-alpha.** The package registers with Inspect and its
> configuration is final in shape, but the transports are still being built.
> Every sandbox operation raises `NotImplementedError` until the contract
> milestone lands.

Trialpool runs [Inspect AI](https://inspect.aisi.org.uk/) evaluation samples
on Kubernetes in sandboxes that are already running. Each sample claims a pod
from a [kubernetes-sigs/agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox)
warm pool, instead of waiting for a fresh pod per sample (or a Helm release,
as Inspect's existing Kubernetes provider does).

It is built to be contributed upstream as agent-sandbox's Inspect
integration.

## Goals

- **Inspect's contract, exactly.** The provider passes Inspect's own sandbox
  conformance suite on both transports, including per-user file permissions
  through symlinks and the read-size limit.
- **Two transports, one behavior.**
  - `pod-exec` uses the Kubernetes exec API (websocket protocol v5, which can
    close stdin) and works with any image that has `/bin/sh`.
  - `sandbox-router` goes through agent-sandbox's sandboxd and router.
  - Both run the same in-sandbox bootstrap, so users, environment, working
    directory and timeouts behave the same way.
- **Honest warm pools.** Every sample records `warm_hit`. A strict mode fails
  a sample instead of quietly cold-starting it, so warm numbers stay warm.
- **Crash-safe.** Claims have deterministic names and carry run, task and
  sample labels, and `trialpool gc --run-id` removes what a crashed run left
  behind.
- **Isolated.** The manifests cover gVisor runtime, default-deny egress and
  Kueue quotas, and an adversarial suite tests them from the agent's side.
- **Measured.** OpenTelemetry spans and Prometheus metrics per phase, plus a
  benchmark protocol that is frozen before any cloud run.

## Usage (target interface)

```python
from inspect_ai import Task, task


@task
def my_eval() -> Task:
    return Task(..., sandbox=("trialpool", "trialpool.yaml"))
```

```yaml
# trialpool.yaml
transport: pod-exec          # or sandbox-router
namespace: evals
pool_miss: error             # fail rather than cold-start
environments:
  default:
    warm_pool: python-312    # a SandboxWarmPool in the namespace
    default_user: agent      # model commands run unprivileged
```

Secrets never go in this file, because Inspect writes the sandbox
configuration into the eval log. Router tokens are read from environment
variables (`TRIALPOOL_SANDBOXD_TOKEN` by default).

## Requirements

- Kubernetes 1.30 or later (for exec protocol v5).
- The agent-sandbox controller v1.0.13 or later, with its extensions (the
  `SandboxTemplate`, `SandboxClaim` and `SandboxWarmPool` CRDs).
- Task images with a POSIX `/bin/sh`. Per-user operations also need the
  container to run as root, plus one of `setpriv`, `runuser` or `su`. Timed
  commands need `timeout` (GNU coreutils or BusyBox).

## Design

[DESIGN.md](DESIGN.md) holds the specification:
- the contract mapping;
- the bootstrap protocol;
- both transports;
- warm-pool and lifecycle rules;
- isolation;
- telemetry;
- the benchmark plan.

## Development

```sh
uv venv --python 3.12
uv pip install -e ".[dev]"
ruff check . && ruff format --check .
mypy
pytest
```

The end-to-end suites (Inspect conformance on kind, isolation on gVisor) are
described in DESIGN.md, section 14, and land with their milestones.

## License

Apache License 2.0. See [LICENSE](LICENSE).
