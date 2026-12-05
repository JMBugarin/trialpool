# Trialpool design

Trialpool is an [Inspect AI](https://inspect.aisi.org.uk/) sandbox provider
that runs each evaluation sample in a `SandboxClaim` adopted from a
[kubernetes-sigs/agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox)
warm pool. It aims at upstream inclusion as
`clients/integrations/inspect` in agent-sandbox.

This document is the specification. Code that disagrees with it is a bug in
one of the two, and changes to the hard requirements need a design review.

## 1. Hard requirements

1. **Two transports behind one internal interface.**
   - `pod-exec`: the Kubernetes pod exec API. Works with any unmodified OCI
     image that has a POSIX `/bin/sh`; no daemon in the image.
   - `sandbox-router`: `k8s-agent-sandbox[async,grpc]` through the
     agent-sandbox router (`sandbox-router-svc`) in tunnel, Gateway or
     in-cluster mode, with `X-Sandboxd-Token` and router authentication.
   - Neither transport port-forwards to a sandbox pod. (Tunnel mode
     port-forwards to the router Service, which is not a sandbox.)
2. **Strict Inspect `SandboxEnvironment` contract.**
   - Implement `task_init`, `sample_init` (`default` first), `exec`,
     `read_file`, `write_file`, `connection` and `sample_cleanup`.
   - An explicit named `user: str | None = None` on `read_file`,
     `write_file`, `exec` and `connection`.
   - Enforce permissions as that user, through symlinks and when creating
     parent directories, or raise `SandboxUserUnsupportedError` before any
     I/O.
   - Enforce `MAX_READ_FILE_SIZE` with `OutputLimitExceededError`, preserve
     CRLF, and raise the exact exception types.
   - Inspect's own conformance suite passes on both transports.
3. **Warm-pool integrity.**
   - Never cold-start silently.
   - Per-sample configuration and files go in after adoption, never through
     claim `env` or `volumeClaimTemplates` (either one forces a cold start).
   - Record `warm_hit: bool` for every sample.
   - Ship tuned controller manifests: `--sandbox-warm-pool-max-refill-rate`,
     `--sandbox-warm-pool-max-batch-size` and `--kube-api-burst`, with
     `--sandbox-warm-pool-replenish-delay=0`.
4. **Crash-safe lifecycle.**
   - A deterministic `claim_name`.
   - `spec.additionalPodMetadata` stamps the run, task and sample IDs on the
     pod.
   - `trialpool gc --run-id ...` removes what a crashed run left behind.
   - Infrastructure failures are kept separate from model failures.
5. **Isolation.**
   - Kueue `LocalQueue`/`ClusterQueue`, `RuntimeClass: gvisor`, and a
     default-deny egress `NetworkPolicy`.
   - An adversarial suite covering:
     - egress and DNS exfiltration;
     - `169.254.169.254`;
     - `/proc` and the breakout surface under gVisor;
     - fork-bomb, PID and memory containment;
     - evaluator-file protection (an unprivileged agent can neither read nor
       change scorer files).
6. **Telemetry.**
   - OTel spans with `claim_create_ms`, `claim_bind_ms`, `file_inject_ms`,
     `exec_ms`, `cleanup_ms`, `warm_hit`, `transport` and `infra_error`.
   - Prometheus metrics for the same quantities.

Benchmark requirements are in section 13 and, once frozen, in
`benchmarks/PROTOCOL.md`.

## 2. Verified facts this design depends on

Pinned versions: `inspect_ai` 0.3.295, `k8s-agent-sandbox` 1.0.13, and the
agent-sandbox controller v1.0.13 (`linux/amd64` and `linux/arm64`). Re-check on
every version bump.

**Inspect contract** (`inspect_ai/util/_sandbox/environment.py`):
- `exec` may raise `SandboxUserUnsupportedError`, `SandboxUnavailableError`,
  `SandboxTimeoutError` (a `TimeoutError` with `reason`), `PermissionError`
  and `OutputLimitExceededError`.
- Limits are read per call from context variables:
  - `MAX_EXEC_OUTPUT_SIZE` (10 MiB);
  - `MAX_READ_FILE_SIZE` (100 MiB);
  - the conformance suite lowers them with `override_max_read_file_size`.
- `_supports_file_user` looks for a keyword-capable `user` parameter;
  `**kwargs` does not count.
- Wrappers that a provider injects (such as `timeout` or a user switch) must
  be called by absolute path, never resolved through the image's `PATH`.
- `SandboxUnavailableError` becomes a `sandbox_unavailable` tool error, never
  model-visible command output.

**Conformance suite** (`inspect_ai/util/_sandbox/self_check.py`):
- Inspect's own runner covers four configurations: local, Docker as root,
  Docker non-root, and Docker non-root on Alpine.
- Root xfails the two write-without-permission checks and skips
  `test_read_file_not_allowed`, because root bypasses mode bits.
- `test_exec_large_command` sends about 1 MiB of argv as 16 × 64 KiB
  arguments.
- `test_exec_input_large` and `test_read_and_write_large_file_binary` move
  50 MiB.
- Per-user checks create accounts with `adduser` run as `user="root"`.

**Kubernetes exec:**
- The API takes no env, cwd or user.
- The command travels in the URL query, so about 1 MiB of argv cannot use it.
- `v4.channel.k8s.io` cannot close stdin, which is why upstream's Harbor
  integration and Inspect's `k8s` provider work around EOF.
- `v5.channel.k8s.io` adds a close signal; the API server supports it from
  Kubernetes 1.30, and every supported release has it.
- `kubernetes_asyncio` 36 asks for v4 by default, but takes an explicit
  protocol.

**k8s-agent-sandbox 1.0.13:**
- `create_sandbox(warmpool, ..., claim_name=, adopt_existing=, labels=,
  pod_labels=, pod_annotations=, env=, volume_claim_templates=)`:
  - `pod_labels` and `pod_annotations` map to `spec.additionalPodMetadata`;
  - `env` and `volume_claim_templates` force a cold start.
- `commands.run(command: str, ...)` takes a shell string and has no stdin and
  no user. Its env and cwd work only with sandboxd.
- The gRPC process API streams output and sends signals, but has no stdin
  either.
- `files.read`/`files.write` stay inside sandboxd's root directory unless
  `allow_unsafe_paths=True`.

**Controller:**
- A claim names its pool in `spec.warmPoolRef.name`, and the adopted Sandbox
  is recorded in the claim annotation `agents.x-k8s.io/sandbox-name`.
- `--kube-api-burst` applies only when `--kube-api-qps` is positive, so the
  tuned manifest sets both.
- A replenish delay above 0 can leave a pool drained after a failed claim
  (`docs/performance-tuning.md`); the manifest sets
  `--sandbox-warm-pool-replenish-delay=0` explicitly.

## 3. Architecture

```
Inspect task ──► TrialpoolSandboxEnvironment          (provider.py)
                   │  contract, limits, error mapping, telemetry
                   ▼
                 Lifecycle                             (lifecycle.py)
                   │  claim create/adopt/delete, warm_hit, gc labels
                   ▼
                 Transport (interface)                 (transport/base.py)
                   ├─ PodExecTransport      v5 websocket exec   (transport/podexec.py)
                   └─ RouterTransport       sandboxd via router (transport/router.py)
                   ▼
                 In-sandbox bootstrap (POSIX sh)       (bootstrap.py)
                   same script and protocol for both transports
```

The transport interface has one operation that matters: run the fixed
bootstrap with a request header and a stdin stream, and return stdout,
stderr and the exit status, with deadlines and byte caps. Everything
user-visible (users, env, cwd, timeouts, file semantics) lives in the
bootstrap and the provider, so both transports behave the same way by
construction and are tested with the same suite.

## 4. User model

- Kubernetes exec cannot choose a user, so switching users requires the
  container to run as root, plus a switch tool in the image. The probe looks
  for these by absolute path, in this order:
  1. `setpriv` (util-linux), which keeps the environment and uses no PAM;
  2. `runuser -m` (util-linux);
  3. `su -m -s /bin/sh` (util-linux or BusyBox).
- `default_user` (per environment) is the user for calls that pass no
  `user`. The hardened setup runs a root container with
  `default_user: agent`. The model's commands then run unprivileged, while
  `user="root"` stays available to setup and scoring code. This is the same
  split as Docker's non-root configuration.
- `user=None` with no `default_user` runs as the container's user, with no
  switch.
- If the requested user differs from the container's user and the container
  is not root, or the image has no switch tool, Trialpool raises
  `SandboxUserUnsupportedError` before any I/O.
- A user missing from `/etc/passwd` raises `SandboxUserUnsupportedError`,
  which Inspect's `test_exec_as_nonexistent_user` accepts.
- After a switch, `HOME` is set from the target's passwd entry (as Docker
  does), and caller env is applied afterwards, so it can override `HOME`.

## 5. Bootstrap protocol

Each transport runs the same argv:

```
/bin/sh -c <BOOTSTRAP> trialpool
```

`BOOTSTRAP` is a constant script. Everything specific to the call travels in
a **request header on stdin**, followed by the caller's input bytes. The
header uses `IFS= read -r` line reads, which POSIX shells perform without
reading ahead on pipes, so the bytes after the header reach the command
untouched.

**Header contents.** The first line is the protocol version, a random
per-call nonce and the mode (`exec`, `read`, `write` or `probe`). Then come
the target user, cwd, timeout, environment entries and argv entries, one item
per line.

**Encoding.** Each item is encoded so it is one line of printable ASCII:
bytes outside a safe set become `\0ooo` octal escapes, and the script decodes
them with the `printf %b` builtin.

- NUL cannot occur in argv or env on POSIX, so the host rejects it with
  `ValueError`.
- Env names must match `[A-Za-z_][A-Za-z0-9_]*`.

**Why stdin and not argv.** Argv is visible to every process in the
container through `/proc/<pid>/cmdline`. Env values often carry credentials,
so they never appear in any command line. The header also removes the URL
size limit: the 1 MiB argv check goes through stdin. The command's own argv
is visible once it runs, exactly as it would be under Docker.

**Execution chain (exec mode).** Every helper is resolved by the probe to an
absolute path. `printf`, `read`, `cd`, `export` and `exec` must be shell
builtins, and the probe verifies that.

```
sh (container user) reads header
  └─ exec $TIMEOUT -k 5 <t>             only when a timeout is set; runs as root
       └─ $SWITCH <user>                only when switching users
            └─ sh: set HOME, export caller env, cd <cwd>
                 └─ check "$1", print "<nonce> ok" on stderr, exec "$@"
```

**Markers.**
- The innermost shell writes `<nonce> ok` on stderr right before it runs the
  command. The host strips that line.
- A wrapper failure writes `<nonce> <kind>` instead and exits without running
  the command. The kinds are `nouser`, `nocwd`, `eacces`, `nohelper`,
  `badheader` and `toolarge`.
- The host reads only the first stderr line. A command cannot spoof a
  wrapper failure, because its output always follows the `ok` line.

**Exit and error mapping (exec).**

| Observation | Result |
| --- | --- |
| `eacces` (a path argv0 that is a directory or not executable) | `PermissionError` |
| `nouser`, or the switch is unsupported | `SandboxUserUnsupportedError` |
| `nocwd` | `ExecResult(success=False, returncode=126)` with a message, as Docker reports a failed chdir |
| Exit 124, 137 or 143 and host elapsed ≥ timeout | `SandboxTimeoutError(reason="command", truncated_output=...)` |
| Exit 124, 137 or 143 before the timeout | an ordinary result (Inspect's two "not raised" checks) |
| No status by timeout + 10 s | close the stream, then `SandboxTimeoutError(reason="no_response")` |
| Combined stdout and stderr over `MAX_EXEC_OUTPUT_SIZE` | stop reading, close, then `OutputLimitExceededError` with truncated output |
| Stream lost, pod gone or helper missing | `TransportError` (a `SandboxUnavailableError`) |

**Timeouts.**
- `timeout` runs as root, outside the user switch, so it can signal the
  user's processes.
- GNU `timeout` signals its whole process group, so background children die
  too (`test_exec_timeout_kills_child_processes`).
- BusyBox `timeout` signals only the child. The Alpine configuration reports
  that limit honestly; it does not hide it.
- If the image has no `timeout` at all, a timed exec raises `TransportError`
  that names the missing helper. Inspect's Docker provider behaves the same
  way.

**Output decoding.**
- stdout and stderr are collected as bytes and decoded once, at the end, as
  UTF-8 with replacement. Decoding per frame would split multi-byte
  characters.
- The `ok` marker is plain ASCII on its own line.

**Probe (`sample_init`, once per environment).** One exec reports the
container uid (from `/proc/self/status`), the switch tool, `timeout` and its
`-k` support, and the absolute paths of `cat`, `ls` and `mkdir`. It also
confirms that the builtins are builtins and that `default_user` exists. The
same exec proves that the container accepts exec. Results are cached per
(warm pool, image digest).

## 6. File operations

Files are always moved by the bootstrap, running **as the target user**.
The kernel's own checks then decide access, including symlink targets and
search permission on every directory in the path. No check is done as root
and then trusted.

**`read_file(file, text, *, user)`**
1. Resolve the user. An unsupported user raises
   `SandboxUserUnsupportedError` before any I/O.
2. The bootstrap, as the user, follows these steps:
   - a directory (after following links) is `IsADirectoryError`;
   - the size from `ls -nLd`, when over the limit, raises
     `OutputLimitExceededError` without transferring the file;
   - otherwise it runs `exec cat -- file`.
3. The host still caps the bytes it receives at the limit plus one, in case
   the file grows.
4. Failures map from the strerror of `cat` or `ls` (run with `LC_ALL=C`) to
   `FileNotFoundError`, `PermissionError` or `IsADirectoryError`, with the
   file name in the message.
5. `text=True` decodes as strict UTF-8, which raises `UnicodeDecodeError`
   the way Inspect expects. No newline translation is applied, so CRLF
   survives.

**`write_file(file, contents, *, user)`**
1. Resolve the user, as for reads.
2. The bootstrap, as the user:
   - a directory is `IsADirectoryError`;
   - otherwise it runs `mkdir -p -- <parent>` (as the user), then
     `exec cat > file` with the contents on stdin.
3. stdin closes through the transport's end-of-stream. Text is encoded as
   UTF-8 with no newline translation.
4. A file that is not writable, or a symlink to one, fails in `open`, before
   anything is truncated, and raises `PermissionError`.
5. Parent directories are created by, and owned by, the target user.

Relative paths resolve against the container's working directory, the same
as `exec` with no `cwd`.

## 7. Pod-exec transport

- `kubernetes_asyncio` loads kubeconfig or in-cluster configuration,
  including exec credential plugins and token refresh. Trialpool opens the
  exec websocket with that client's session, URL and auth headers, and asks
  for `v5.channel.k8s.io` only. If the server answers with anything else,
  the run stops with a clear error. There is no silent fallback to v4
  semantics.
- Frames:
  - channel 0 carries stdin, sent in chunks of at most 256 KiB, with the
    websocket's own backpressure;
  - channels 1 and 2 carry stdout and stderr;
  - channel 3 carries the status;
  - `[255, 0]` closes stdin.
- The exec status JSON on channel 3 gives the exit code. A stream that ends
  without a status is a `TransportError`.
- A per-process semaphore (`exec_concurrency`) bounds open exec streams, so
  a large run cannot overload the API server. The wait for a slot does not
  count against a command's timeout.
- No `kubectl`, no port-forward and no daemon in the image.

## 8. Sandbox-router transport

- Pods use agent-sandbox's "inject the binary" topology:
  - an init container copies `sandboxd` into a shared volume;
  - the unmodified task image runs it as PID 1 (`--root-dir`, REST port
    8080, gRPC port 9090);
  - readiness is checked on `/v1/health`.
- The template runs sandboxd as root so user switching works, and the
  bootstrap drops privileges as in section 4.
- Connection modes:
  - `tunnel`: `SandboxdRouterTunnelConnectionConfig`, for a laptop or CI
    outside the cluster;
  - `in-cluster`: `SandboxdInClusterConnectionConfig`, for a driver Job;
  - `gateway`.
  - Tokens come from environment variables named in the configuration:
    `X-Sandboxd-Token`, and the router bearer that the router strips.
    They never appear in the configuration or the eval log.
- sandboxd has no stdin. The header and input are written with
  `files.write` into a root-only (0700) staging directory. The run command
  is the same bootstrap with stdin redirected from that file, and the
  bootstrap unlinks the file as soon as it is open.
- Binary payloads, such as `read_file` output, are staged the same way and
  fetched with `files.read`. Text output returns through the run API.
- Deadlines and output caps match pod-exec. The `timeout` inside the
  sandbox is still what kills the command.

## 9. Warm-pool integrity

- Claims reference a `SandboxWarmPool`. Per-sample data never goes in the
  claim:
  - Inspect writes `Sample.files` through `write_file` after `sample_init`
    returns;
  - `setup` runs through `exec`;
  - claim `env` and `volumeClaimTemplates` are never set.
- **`warm_hit`** is derived from API-server facts, not from timing guesses:
  the Sandbox named by the claim's `agents.x-k8s.io/sandbox-name` annotation
  must have been created by the warm-pool controller, and must already have
  existed when the claim was created. Both checks must agree, or the sample
  records `warm_hit=false` with a reason.
- `pool_miss: record` (the default) keeps a cold sandbox, records
  `warm_hit=false` and logs a warning. `pool_miss: error` raises
  `PoolMissError`. Warm benchmark arms use `error`, so a "warm" number cannot
  include a cold start.
- `deploy/controller/` ships the tuned flags:
  - a positive `--kube-api-qps` with `--kube-api-burst` above the worker
    count;
  - `--sandbox-warm-pool-max-batch-size`;
  - `--sandbox-warm-pool-max-refill-rate`;
  - `--sandbox-warm-pool-replenish-delay=0`.

  The values come from `dev/load-test` runs and are recorded with the
  benchmark.

## 10. Lifecycle and crash safety

- **Identity.** Run ID, task, sample ID and epoch come from Inspect's
  active-sample context. The claim name is
  `tp-<first 20 hex of sha256(run, task, sample, epoch, environment)>`: a
  valid DNS-1123 name, stable across a sample retry within the run.
- **Labels and annotations.**
  - Claims and pods (through `additionalPodMetadata`) carry
    `trialpool/run-id`, `trialpool/task`, `trialpool/sample` and
    `trialpool/epoch`.
  - Label values are hashed or sanitized to the label rules.
  - Annotations carry the raw values.
- **Retry.** If a claim with the deterministic name already exists, it is
  left over from an earlier attempt. Trialpool deletes it, waits for the
  deletion, and creates a fresh one. A sample never adopts a used sandbox.
- **Cleanup.**
  - `sample_cleanup` deletes the sample's claims, even when interrupted.
  - `task_cleanup(cleanup=True)` deletes any claim with this run's label
    that is still there.
  - `inspect sandbox cleanup trialpool [id]` and `trialpool gc --run-id RUN`
    do the same from the CLI.
  - Claims also set `shutdownAfterSeconds` as a last line of defense against
    a killed driver.
- **Failures** follow the taxonomy in `trialpool/errors.py`:
  - claim, bind and injection failures and broken streams raise
    `InfraError` subclasses, are retryable, and are recorded with
    `infra_error=true`;
  - command outcomes are model results.

## 11. Isolation

- **Kueue.** A `ClusterQueue` with CPU and memory quotas, plus a
  `LocalQueue` per namespace, following upstream's `kueue-agent-sandbox`
  example. Admission gates warm-pool pods, so the pool itself respects the
  quota.
- **Runtime.** Templates set `runtimeClassName: gvisor`. On kind, CI runs
  runc for the contract and a gVisor-enabled node for the isolation suite.
  GKE Sandbox provides gVisor natively.
- **Network.** A default-deny egress `NetworkPolicy` for sandbox pods,
  including DNS. Allowed egress is opt-in per task.
- **Pod hardening.**
  - No service account token mounted.
  - `allowPrivilegeEscalation` stays at its default (setuid binaries
    remain usable), so CTF-style tasks keep working.
  - The Pod Security level is recorded in the manifests.
- **Adversarial suite** (`tests/adversarial`), each case run from the
  agent's point of view through the provider:
  - TCP, UDP and DNS egress, and DNS tunneling;
  - the cloud metadata IP `169.254.169.254`;
  - `/proc` and `/sys` exposure and kernel surface under gVisor;
  - fork bomb, PID limit and memory limit, where the pod is contained and
    the node stays healthy;
  - scorer files owned by root with mode 0600, which `default_user` can
    neither read nor change;
  - agent writes to paths the scorer later reads.

## 12. Telemetry

- Tracer `trialpool` creates one span per sample phase, plus one per exec
  and file operation.
- Span attributes:

  | Attribute | Meaning |
  | --- | --- |
  | `claim_create_ms` | POST of the claim until the API server accepts it |
  | `claim_bind_ms` | Claim accepted until the sandbox is Ready and the probe succeeds |
  | `file_inject_ms` | Total `write_file` time between `sample_init` and the sample's first `exec` |
  | `exec_ms` | Per exec, from slot acquired to status received |
  | `cleanup_ms` | `sample_cleanup` start until the claims are gone |
  | `warm_hit` | Whether the claim adopted a pre-warmed sandbox |
  | `transport` | `pod-exec` or `sandbox-router` |
  | `infra_error` | Whether an `InfraError` ended the phase |

- Prometheus histograms and counters with the same names in seconds, served
  from an optional metrics port. Labels are `transport`, `warm_hit` and
  `phase`. There are no per-sample labels, to keep cardinality bounded.
- With no OTel SDK configured, the API calls do nothing.

## 13. Benchmarks (summary)

`benchmarks/PROTOCOL.md` is frozen, and reviewed, before any cloud spend.
Results are published verbatim, including the runs that go badly.

- **Arms:**
  - local Docker;
  - `inspect_k8s_sandbox`;
  - Trialpool pod-exec, cold and warm;
  - Trialpool sandbox-router, cold and warm.
- **Concurrency:** 1, 8 and 32.
- **Benchmark A** (mock or cached model): HumanEval (164 samples) plus one
  multi-step bash workload.
  - Metrics: time-to-ready p50, p95 and p99; warm-hit rate; exec p95;
    wall-clock speedup; GKE Spot cost per 100 samples.
- **Benchmark B** (live model, bounded): HumanEval plus one agentic bash set,
  3 epochs, with a full cost breakdown.
- **Environment:**
  - CI runs on kind at $0.
  - The cloud run uses one ephemeral GKE cluster with GKE Sandbox (gVisor)
    and Spot nodes, torn down at the end, with the teardown verified.
  - The Inspect driver runs inside the cluster as a Job, so laptop-to-API
    latency does not bias either transport.

## 14. Testing

- **Unit** (`tests/unit`): the bootstrap header encoder and decoder, the
  error mapping, configuration, and the provider against a fake transport
  that executes the real bootstrap in a local `sh`.
- **Contract** (`tests/e2e`): Inspect's `self_check` on kind, for each
  transport, against Debian root, Debian non-root (root container plus
  `default_user`) and Alpine non-root images. The xfails and skips are the
  same as Inspect's own Docker runner, and any extra one needs a written
  reason in the runner.
- **Isolation** (`tests/adversarial`), on a gVisor node.
- A test that can flake is fixed, not retried into passing.

## 15. Upstream path

- The repository root maps to `clients/integrations/inspect/`:
  - package directory, `pyproject.toml` with setuptools and
    `setuptools_scm`;
  - tests under `tests/unit`.
- At PR time:
  - the distribution is renamed after upstream's pattern
    (`k8s-agent-sandbox-inspect`);
  - license headers are added with upstream's `dev/tools/fix-boilerplate`;
  - the suite is registered in `dev/tools/test-unit`.
- An issue goes first, with the benchmark results.
- Contributing needs the CNCF CLA.

## 16. Open questions for review

1. Should `pool_miss` default to `record` or to `error`?
2. A container that cannot run as root loses user switching. Should the
   provider refuse to start when `default_user` is set but switching is
   impossible, or degrade per call?
3. Should `no_new_privs` (`setpriv --no-new-privs`) be an opt-in hardening
   flag for the agent user? It breaks setuid-based tasks.
4. Should a missing cwd return `ExecResult(126)`, matching Docker, or raise?
5. Should numeric users without a passwd entry be accepted (setpriv only)?
