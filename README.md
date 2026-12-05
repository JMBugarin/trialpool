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
  - `pod-exec` uses the Kubernetes exec API with unmodified runnable
    Linux images, including shell-less images, on amd64 or arm64. No
    daemon runs in the sandbox. See the template prerequisites in
    [the launcher specification](DESIGN.md#4-the-launcher).
  - `sandbox-router` goes through agent-sandbox's sandboxd and router, with
    authentication on every call.
  - Both drive the same small launcher binary, which the pod template adds
    through an init container. Users, environment, working directory,
    timeouts and process cleanup therefore behave the same way.
- **Honest warm pools.** Every sample records `warm_hit` with the evidence
  behind it. By default a sample fails instead of quietly cold-starting, so
  warm numbers stay warm.
- **Crash-safe.** Claims have deterministic names, carry run, task and
  sample labels, and expire on their own. `trialpool gc --run-id` removes
  what a crashed run left behind.
- **Isolated.** The manifests cover the gVisor runtime, default-deny egress,
  memory and PID limits, authenticated daemons and Kueue quotas, and an
  adversarial suite tests them from the agent's side.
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
transport: pod-exec          # or sandbox-router (then add a router: section)
namespace: evals
isolation_profile: hardened  # use the hardened deployment for untrusted workloads
pool_miss: error             # the default: fail rather than cold-start
environments:
  default:
    warm_pool: python-312    # a SandboxWarmPool in the namespace
    default_user: agent      # model commands run unprivileged
```

Secrets never go in this file, because Inspect writes the sandbox
configuration into the eval log. Router credentials are read from
environment variables. `TRIALPOOL_SANDBOXD_TOKEN` holds the seed for
per-Pod tokens and `TRIALPOOL_ROUTER_SIGNING_KEY` holds the scoped token
signing seed by default.

## Requirements

- The agent-sandbox controller v1.0.13 or later, with its extensions (the
  `SandboxTemplate`, `SandboxClaim` and `SandboxWarmPool` CRDs).
- Templates with the launcher init container, read-only mount and startup
  wiring. Running as another user needs the container to run as root.
- For `sandbox-router`: sandboxd in the template (agent-sandbox's
  inject-the-binary topology) and the router with its pod cache enabled.

## Design

[DESIGN.md](DESIGN.md) holds the specification:
- the contract mapping;
- the launcher and its protocol;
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
described in DESIGN.md, section 17, and land with their milestones.
`dev/check-wheel.sh` and `dev/check-nested-build.sh` verify the built
package outside the checkout, standalone and in the upstream layout.

## License

Apache License 2.0. See [LICENSE](LICENSE).
