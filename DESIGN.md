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
   - `pod-exec`: the Kubernetes pod exec API. The target is any unmodified
     OCI image, including images with no shell, without a daemon. Section 4
     records the supported Linux matrix and template prerequisites.
     Commands run through the Trialpool launcher, a static binary that the
     pod template adds with an init container and a read-only volume
     (section 4). The task image itself is unchanged.
   - `sandbox-router`: sandboxd's gRPC process API using
     `k8s-agent-sandbox[async,grpc]` through the agent-sandbox router
     (`sandbox-router-svc`), reached through a tunnel to the router
     Service, the router Service's cluster DNS name, or a Gateway. Every RPC
     carries `X-Sandboxd-Token` and router authentication (section 10).
   - Neither transport port-forwards to, or dials, a sandbox pod. Tunnel
     mode port-forwards to the router Service only.
2. **Strict Inspect `SandboxEnvironment` contract.**
   - Implement `task_init`, `sample_init` (`default` first), `exec`,
     `read_file`, `write_file`, `connection`, `sample_cleanup` and
     `task_cleanup`, plus `cli_cleanup`.
   - An explicit named `user: str | None = None` on `read_file`,
     `write_file`, `exec` and `connection`.
   - Enforce permissions as that user, through symlinks and when creating
     parent directories, or raise `SandboxUserUnsupportedError` before any
     I/O.
   - Enforce `MAX_READ_FILE_SIZE` with `OutputLimitExceededError`, preserve
     CRLF, and raise the exact exception types.
   - Inspect's own conformance suite passes, unchanged, on both transports.
3. **Warm-pool integrity.**
   - Never cold-start silently.
   - Per-sample configuration and files go in after adoption, never through
     claim `env` or `volumeClaimTemplates` (either one forces a cold start).
   - Record `warm_hit` for every sample, with the evidence (section 11).
   - Ship tuned controller manifests: `--sandbox-warm-pool-max-refill-rate`,
     `--sandbox-warm-pool-max-batch-size` and `--kube-api-burst` (with a
     positive `--kube-api-qps`), and
     `--sandbox-warm-pool-replenish-delay=0`.
4. **Crash-safe lifecycle.**
   - A deterministic `claim_name`.
   - `spec.additionalPodMetadata` stamps the run, task and sample IDs on the
     pod, using label keys the controller accepts (section 12.8).
   - `trialpool gc --run-id ...` removes what a crashed run left behind.
   - Infrastructure failures are kept separate from model failures.
5. **Isolation.**
   - Kueue `LocalQueue`/`ClusterQueue`, `RuntimeClass: gvisor`, a
     default-deny egress `NetworkPolicy`, required memory limits and a PID
     limit, and authenticated daemons.
   - An adversarial suite covering:
     - egress and DNS exfiltration;
     - `169.254.169.254`;
     - `/proc` and the breakout surface under gVisor;
     - fork-bomb, PID and memory containment;
     - evaluator-file protection (an unprivileged agent can neither read,
       change nor replace scorer files).
6. **Telemetry.**
   - OTel spans with `claim_create_ms`, `claim_bind_ms`, `file_inject_ms`,
     `exec_ms`, `cleanup_ms`, `warm_hit`, `transport` and `infra_error`.
   - Prometheus metrics for the same quantities.

Benchmark requirements are in section 16 and, once frozen, in
`benchmarks/PROTOCOL.md`.

## 2. Verified facts this design depends on

Pinned versions: `inspect_ai` 0.3.295, `k8s-agent-sandbox` 1.0.13, and
agent-sandbox v1.0.13 (controller, sandboxd and router). Paths below are in
those sources. Re-check every fact on a version bump.

### 2.1 Inspect

- **Exceptions** (`util/_sandbox/environment.py`):
  - `exec` may raise `SandboxUserUnsupportedError`,
    `SandboxUnavailableError` (provider machinery unavailable),
    `SandboxTimeoutError` (with `reason`: `"command"`, `"no_response"` or
    `"unknown"`), `PermissionError` and `OutputLimitExceededError`.
  - A missing caller-specified executable is an ordinary failed
    `ExecResult`, not an exception.
  - `read_file` raises `FileNotFoundError`, `PermissionError`,
    `IsADirectoryError`, `UnicodeDecodeError` (text mode),
    `OutputLimitExceededError` and `SandboxUnavailableError`.
  - `write_file` raises `PermissionError`, `IsADirectoryError` and
    `SandboxUserUnsupportedError`.
  - `user` may be a username or a UID.
- **Limits.** Each output stream of `exec` is limited separately to
  `MAX_EXEC_OUTPUT_SIZE` (10 MiB). Above it a provider may raise or return
  the trailing part. `read_file` always raises
  `OutputLimitExceededError(MAX_READ_FILE_SIZE_STR, None)` above
  `MAX_READ_FILE_SIZE` (100 MiB). Both limits are context variables, read per
  call (`limits.py`).
- **Command resolution.** `cmd[0]` resolves through the sandbox's own `PATH`,
  with `env` applied first. Any wrapper a provider inserts runs with the
  user's authority and must be launched by absolute path. `env` must go
  through the exec API, never through a prefixed `env K=V`.
- **Lifecycle** (`_eval/task/run.py`, `util/_sandbox/context.py`):
  - Inspect may call `task_init` again after a failure, and calls no cleanup
    for a failed `task_init`.
  - `task_init` and `task_cleanup` run once per sandbox configuration and
    run, with the task names `"startup"` and `"shutdown"`; `sample_init`
    gets the task's unqualified name and `sample_cleanup` the qualified one.
    With `--no-sandbox-cleanup` Inspect calls no `sample_cleanup` at all.
  - If writing `Sample.files` or the setup script fails after `sample_init`
    returned, Inspect calls `sample_cleanup(..., interrupted=True)` itself.
  - Once files and setup are done, Inspect calls `connection()` on every
    environment of every sample. It skips `NotImplementedError` and
    `ConnectionError`; any other exception fails the sample.
  - Between `sample_init` and publishing `ActiveSample.sandbox_environments`,
    Inspect writes `Sample.files` with `write_file` and runs the setup script
    with `write_file` plus three `exec` calls (`chmod`, the script, `rm`).
  - Inspect's own setup and privileged helpers launch `/bin/sh` by absolute
    path. A shell-less image therefore cannot use setup scripts, even though
    Trialpool needs no shell. The root-access probe may record an ambiguous
    verdict on this image; Inspect still returns the environment for
    direct exec and file calls.
  - `sample_active()` exposes `run_id`, `eval_id` (one per task instance),
    the sample (with its `id`) and `epoch`. Inspect's direct conformance
    runner calls providers with no active sample.
  - `SandboxConnection` has `type`, `command`, `vscode_command`, `ports` and
    `container`.
- **Conformance suite** (`util/_sandbox/self_check.py`):
  - Inspect's own runner covers local, Docker as root, Docker non-root and
    Docker non-root on Alpine.
  - Root xfails the two write-without-permission checks and skips
    `test_read_file_not_allowed`, because root bypasses mode bits.
  - `test_exec_large_command` sends 16 × 64 KiB arguments.
    `test_exec_input_large` and `test_read_and_write_large_file_binary` move
    50 MiB.
  - Per-user checks create accounts during the sample, with `adduser` run as
    `user="root"`.
  - `test_exec_timeout_kills_child_processes` puts `#` before `&`, so its
    "background" child is a comment and the test does not exercise child
    cleanup. Trialpool adds its own test (section 17).

### 2.2 Docker reference behavior

Inspect's Docker provider is the reference. Measured on Docker 29 and read
from `util/_sandbox/docker/`:

- A missing executable returns exit 127 with runc's
  `exec: "X": executable file not found in $PATH`. A non-executable file
  returns 126 with "permission denied", which Inspect raises as
  `PermissionError`.
- `docker exec -w <missing directory>` returns 127.
- An unknown user fails with "unable to find user X: no matching entries in
  passwd file": exit 126 before Engine 28.5.2, exit 1 after. Docker's
  `read_file` and `write_file` raise `SandboxUserUnsupportedError` for it
  (`raise_for_unsupported_user`).
- After the main process exits, `docker exec` waits up to about 2 seconds for
  the output streams to close, then returns. Background processes keep
  running: `sh -c 'sleep 10 & echo a'` returns `a` after 2.1 s and the sleep
  survives; output written within the 2 s window is returned.
- Timed commands run inside `timeout -k 5`.

### 2.3 Kubernetes exec

- The exec API takes no env, cwd or user, and the command travels in the
  URL.
- Channels: 0 stdin, 1 stdout, 2 stderr, 3 a `metav1.Status` (success, or a
  failure with reason `NonZeroExitCode` and an `ExitCode` cause), 4 resize.
- `v5.channel.k8s.io` adds a stdin half-close (API server 1.30 and later).
  `v4.channel.k8s.io` has none.
- `kubernetes_asyncio` 36's `WsApiClient` sets a raw v4 header and does not
  pass `protocols` to aiohttp, and its preloading path decodes and merges
  frames. Trialpool opens the websocket itself (section 9).

### 2.4 agent-sandbox controller v1.0.13

- **Claim spec** (`extensions/api/v1beta1/sandboxclaim_types.go`):
  - `warmPoolRef.name` (required);
  - `lifecycle`: `shutdownTime` (absolute), `ttlSecondsAfterFinished`, and
    `shutdownPolicy` (`Retain`, the default, `Delete` or
    `DeleteForeground`);
  - `additionalPodMetadata`;
  - `env` and `volumeClaimTemplates`, either of which forces a cold start
    (`claimForcesColdStart`).
- **Pod metadata validation:**
  - Label keys in `additionalPodMetadata` need a domain from the controller's
    allowlist: by default `sandbox.users.io` and its subdomains. The
    `allowed-label-domains` key of the `agent-sandbox-config` ConfigMap
    replaces the default. Any other domain gives the claim `Ready=False`,
    reason `InvalidMetadata` (`docs/configuration.md`,
    `validateAdditionalPodMetadata`).
  - Annotations are checked against a separate blocklist of system domains.
  - Label values are at most 63 characters.
- **Adoption** (`extensions/controllers/sandboxclaim_controller.go`):
  - The controller prefers a Ready candidate, but adopts the first unready
    candidate as a fallback. It waits up to 2 s
    (`DefaultWarmCandidateGracePeriod`) for candidates to get pod IPs before
    it creates a cold sandbox. An empty pool goes straight to cold creation.
  - On adoption it removes the pool labels, sets
    `agents.x-k8s.io/launch-type=warm`, moves the controller owner reference
    from the pool to the claim, and sets `agents.x-k8s.io/claim-uid` to the
    claim UID on the Sandbox and its pod template. Cold creation sets the
    same identity label, makes the claim the controller owner, and sets
    `launch-type=cold`.
  - The claim's `status.sandbox.name` names the bound Sandbox. The
    `agents.x-k8s.io/sandbox-name` annotation records the assignment.
- **Flags:** `--kube-api-burst` applies only with a positive `--kube-api-qps`.
  A replenish delay above 0 can leave a pool drained after a failed claim
  (`docs/performance-tuning.md`).

### 2.5 sandboxd and the router (v1.0.13)

- **sandboxd** (`packages/sandboxd/`):
  - `ProcessService.Start` streams `init{process_id}`, `stdout` bytes,
    `stderr` bytes and `exit{exit_code}`. `WriteStdin` takes byte chunks or an
    explicit EOF. `SendSignal` sends `SIGINT`, `SIGTERM` or `SIGKILL`.
    Non-PTY processes get pipes.
  - `Start` puts the process in a new process group, and SIGKILLs that group
    when the RPC's context ends, then walks descendants and attempts a
    direct PID kill.
  - The default working directory is `--root-dir` (default `/workspace`). A
    requested cwd must stay under it.
  - It listens on `0.0.0.0`. Authentication is on only with
    `--auth-token-sha256` or `--auth-token-file`.
  - Topology B in `USER_GUIDE.md`: an init container copies the static
    sandboxd binary into an `emptyDir`, and the unmodified image runs it.
- **Router** (`sandbox-router/README.md`):
  - Port 8080 serves HTTP/1 and h2c. A TLS listener is optional.
  - Native gRPC needs `x-sandbox-id` and an explicit `x-sandbox-port` on
    every RPC, including follow-up `WriteStdin` and `SendSignal` calls.
    `x-sandbox-namespace` defaults to `default`.
  - Warm-pool sandboxes have no per-sandbox Service, so routing to them needs
    the router's pod cache (`--cache-enabled=true`) and its name index.
  - `--authz-mode` is `allow-all` (the default), `tokenreview`
    (authentication only) or `scoped-token` (v2 binds the token to one
    Sandbox and requires the cache). The router consumes and strips
    `Authorization`.
  - `--max-request-body-bytes` caps the bytes uploaded in one RPC (default
    unlimited). `--grpc-proxy-timeout` defaults to no cap. The router never
    replays an RPC.
- **Python SDK** (`k8s_agent_sandbox`):
  - `SandboxdRouterTunnelConnectionConfig` port-forwards (with `kubectl`) to
    `svc/sandbox-router-svc`. Its connector's `grpc_channel()` returns a
    channel with the routing metadata and both credentials.
  - `SandboxdInClusterConnectionConfig` dials the sandbox Service or pod IP
    directly, bypassing the router. `SandboxGatewayConnectionConfig`
    resolves an HTTP URL and has no sandboxd path. Trialpool uses neither.
  - `commands.run` and `files.read` buffer and decode whole payloads.
    Trialpool uses neither.
  - The generated `process.v1` stubs ship in the SDK
    (`k8s_agent_sandbox/_proto/process/v1`).

## 3. Architecture

```
Inspect task ──► TrialpoolSandboxEnvironment                  provider.py
                   │  contract, limits, error mapping, telemetry
                   ├──► Lifecycle      claims, warm evidence,     lifecycle.py
                   │                   holder leases, gc
                   └──► SandboxCore    launcher protocol client   core.py, protocol.py
                          │  one byte-stream session per operation
                          ▼
                        Transport (interface)                     transport/base.py
                          ├─ PodExecTransport   exec websocket    transport/podexec.py
                          └─ RouterTransport    sandboxd gRPC     transport/router.py
                                                via the router
                          ▼
                        launcher (static binary in the pod)       launcher/
```

A transport does one thing: run the fixed launcher argv in the task
container and give the core a byte writer for the launcher's stdin, byte
readers for its stdout and stderr, and the process's final status, plus
`abort()`. Users, environment, working directory, timeouts, process cleanup
and file semantics all live in the launcher and the core, so both transports
behave the same way by construction and are tested with the same suites.

## 4. The launcher

A static Go binary (no cgo, Linux amd64 and arm64) is copied by a
digest-pinned init container into a read-only task-container mount backed by
an `emptyDir` with a 64 MiB limit. The installer verifies the copy and
sets mode 0555. The trusted renderer uses `launcher_path` (default
`/.trialpool/launcher`) for installation, validation, bootstrap and both
transports' argv. Kubelet expands `$(NAME)` and `$$` in a container's
command and args only, so the installer's destination and the task
command carry the path escaped (each `$` doubled), while mount paths and
the exec API's `command` values carry it literally. Validate the actual mount, installer image and absolute
path on the template and bound Pod. Hardened containers lack the
capabilities and host mounts needed to alter the mount.

**Image and working directory.** Use a digest-pinned runnable Linux image
on a supported architecture. Resolve its OCI config for that architecture
at template render time. Write an explicit, absolute task-container
`workingDir` to the template, taking a template override first, then OCI
`Config.WorkingDir`, then `/` for an empty OCI setting. Persist the resolved
value in the immutable deployment revision. The sample's `WORKDIR` is
`EnvironmentSpec.working_dir` if supplied, otherwise that value. Validate the
base directory exists in the probe as the default user. Absolute caller
paths keep their meaning. Relative paths and relative `exec.cwd` resolve
against `WORKDIR`. Never read PID 1's current directory to derive it.

**Startup and container incarnation.** The trusted template starts
`[launcher_path, "boot", "--", ...entrypoint]` as PID 1. For pod-exec,
resolve the normal image/template entrypoint and args at render time and
preserve them byte for byte as `entrypoint`. Escape kubelet variable
interpolation in the rendered argv. The bootstrap execs the program in
the configured startup directory. For router mode, the
entrypoint is sandboxd from its topology B binary injection, with the
pinned flags in section 10. The image's program is runnable via launcher
`exec` or configured `connect_argv`. A task that needs a continuously
running image service in router mode must provision that startup in its
template. Pod-exec has no resident Trialpool daemon and needs a live
container; an image that exits immediately needs a template startup
override. Neither mode needs a shell in the image.

Before exec, `boot` publishes 32 bytes from the kernel random source in
`/.trialpool-instance/nonce` by exclusive creation (directory 0700, file
0400, owned by the container startup identity). This path is in the
container's private, writable OCI root layer, with no volume mount at the
path or any ancestor. It must be absent in the image, and each container
restart must get a fresh writable layer. Validate these prerequisites and
refuse a preexisting path, a symlink, a short record or an inaccessible
record. The serve process reads it as the container identity. Pod UID is
supplied by a protected Downward API volume and container name by the
trusted template. The launcher computes the instance bytes as
`SHA256(UTF-8(pod UID) || 0x00 || UTF-8(container name) || 0x00 || nonce)`.
Hardened mode keeps boot and serve privileged relative to the agent, so the
agent cannot replace the record. Contract-mode templates starting natively
as non-root need an equivalent private writable root-layer location
provisioned by the template runtime for that UID, with the location fixed
in the trusted bootstrap and serve deployment configuration. The
contract profile is for trusted workloads.

The owner's broad unmodified-OCI requirement is met for supported runnable
Linux images with this template wiring, including shell-less images. The
template needs the mount, bootstrap and instance-state prerequisites above.
Images for other OS/architectures or templates providing no writable
per-incarnation state are outside the implemented matrix. Inspect's
shell-based setup scripts still require a shell in the image (section 2.1).

**Subcommands and settings.** The binary runs `serve` (5.1),
`boot -- [program...]`, `install DEST` (the init container's verified
copy), `install-scorer PATH` (14.4) and `version`. The trusted template
sets every deployment setting explicitly in the task container's `env`,
which takes precedence over the image environment and `envFrom`, so
neither can supply one: `TRIALPOOL_CONTAINER_NAME` (a DNS label,
required by `serve`), `TRIALPOOL_POD_UID_FILE` (default
`/.trialpool-meta/uid`), `TRIALPOOL_INSTANCE_DIR` (default
`/.trialpool-instance`) and `TRIALPOOL_EXTRA_GIDS` (section 6; empty when
the Pod sets no groups). The renderer refuses a task container whose own
`env` already names one. Settings paths must be clean absolute
paths below `/`, with no `.` or `..` component and no repeated or trailing
slash. Before creating the record, `boot` resolves symbolic links in the
ancestors, because mkdir follows them, and refuses the resolved path when
it or an ancestor other than `/` is a mount point. `boot`
with no program stays resident as a minimal init that reaps orphans and
exits 0 on TERM or INT; below another init it marks itself a child
subreaper. Kubernetes creates a new container, with a fresh writable
layer, for every restart. Docker's `restart` reuses the layer. Under runc
`boot` then finds its earlier record and refuses to start, so the
container stays down. gVisor keeps root-filesystem changes in its own
overlay and drops them on restart, so `boot` creates a new instance, which
the host fences before BIND. The contract suite checks both.

## 5. Launcher protocol (TPL/1)

### 5.1 Invocation

Both transports start `[launcher_path, "serve"]` in non-PTY mode.
No caller data goes in launcher argv, transport launch env or the exec URL.
The launcher inherits the task container's environment. In router mode the
daemon inherits it and passes it through with an empty `env_vars`.

### 5.2 Frames

Frame encoding is `type:u8 | length:u32 | payload[length]`. All binary
integers in TPL/1 are unsigned big-endian. Transport messages can split or
combine any number of frame bytes. The receiver validates a frame's type
and length as soon as its five head bytes arrive, before buffering any of
its payload, however the bytes are split. After a framing error it keeps
nothing and rejects the rest of the stream. Maximum payload is 1 MiB
except HEADER (8 MiB), RESULT (64 KiB) and the smaller fixed bounds below.

| Direction | Type | Name | Payload |
| --- | --- | --- | --- |
| Host to launcher | `0x01` | HEADER | Operation TLVs (5.3) |
| Host to launcher | `0x02` | DATA | 1 to 1,048,576 application bytes |
| Host to launcher | `0x03` | END | Empty |
| Host to launcher | `0x04` | CANCEL | Empty |
| Host to launcher | `0x05` | BIND | Binding TLVs (5.3), at most 4 KiB |
| Host to launcher | `0x06` | RESIZE | `cols:u16 | rows:u16`, both nonzero |
| Launcher to host | `0x10` | HELLO | `version:u16 = 1 | instance[32]` |
| Launcher to host | `0x11` | STARTED | `pid:u32`, nonzero, of stage 1 |
| Launcher to host | `0x12` | OUT | 1 to 1,048,576 stdout bytes (merged PTY output in connect) |
| Launcher to host | `0x13` | ERR | 1 to 1,048,576 stderr bytes |
| Launcher to host | `0x14` | DATA | 1 to 1,048,576 read-file bytes |
| Launcher to host | `0x15` | CREDIT | `n:u32`, positive grant of DATA payload bytes (5.5) |
| Launcher to host | `0x16` | READY | Empty, user verified by stage 1 |
| Launcher to host | `0x1F` | RESULT | Strict UTF-8 JSON (5.4) |

Only these frames go to launcher stdout. Its stderr is a bounded diagnostic
channel for launcher failures, with no request data or credentials.

### 5.3 BIND and HEADER TLVs

Each payload starts with `version:u16 = 1` followed by zero or more
`tag:u8 | length:u32 | value[length]` fields with no padding or trailer.
Receivers accept any field order, except that repeated ARGV fields
preserve argv order. The host writes fields in ascending tag order.
`tests/vectors/tpl1.json` holds exact-byte vectors and rejections for
BIND, HEADER, launcher frame streams, HELLO and RESULT; the Go launcher
and the Python host both check all of them.
Fields are singletons except ARGV and ENV. Unknown tags, duplicates of
singletons and fields outside their allowed frame/mode are malformed.

| Tag | Field | Encoding and presence |
| --- | --- | --- |
| `0x01` | MODE | BIND, required u8. `1` exec, `2` read, `3` write, `4` probe, `5` connect |
| `0x02` | USER | BIND, optional nonempty raw account name or decimal UID. Absent means inherit (6) |
| `0x03` | INSTANCE | BIND, required 32 bytes copied from the expected HELLO |
| `0x04` | NO_NEW_PRIVS | BIND, required u8, `0` or `1` |
| `0x05` | WORKDIR | HEADER, required nonempty absolute directory in every mode |
| `0x06` | CWD | HEADER, optional nonempty directory for exec only. May be absolute |
| `0x07` | PATH | HEADER, required nonempty file path for read/write only. May be absolute |
| `0x08` | ARGV | HEADER, 1 to 65,536 for exec/connect; first argument nonempty (absolute in connect), subsequent arguments may be empty |
| `0x09` | ENV | HEADER, up to 4,096 for exec/connect. Split on the first `=`, with a nonempty unique name and a possibly empty value |
| `0x0A` | TIMEOUT_MS | HEADER, optional positive u64 for exec only, starts at validated HEADER receipt. Absence means no command deadline |
| `0x0B` | LIMIT | HEADER, required u64 for read only. Zero permits an empty file |
| `0x0C` | BUDGET_MS | HEADER, required positive u64 in all modes. Infrastructure or file deadline from validated HEADER receipt |
| `0x0D` | WINSIZE | HEADER, required for connect only, same four bytes as RESIZE |

Encode Python strings as filesystem bytes (UTF-8 with surrogateescape on
the Linux driver). Byte strings cannot contain NUL. Environment names can
contain any bytes except NUL and `=`, independent of the stricter
configuration keys that name host credential variables. Integer values
used as durations must fit a signed 64-bit nanosecond duration after
conversion; read LIMIT must be at most `2^63 - 2` for the LIMIT+1 check.
Validate the entire frame before acting. There is no shell expansion.
Omitted user and CWD remain distinct from empty fields, which are errors.

### 5.4 RESULT

RESULT is the last frame. It has exactly these keys. Receivers reject
missing, duplicate and unknown keys, bad types and inconsistent values.
Only keys the table allows to be null may be null: `op`, `exit_code`,
`signal`, `error`, `cleanup` and `probe`, and inside their objects
`errno`, `syscall` and `survivors`. Integers are JSON integers within the
signed 64-bit range, never written `-0`; floats, NaN and infinities are
rejected.

| Key | Value |
| --- | --- |
| `v` | JSON integer 1 |
| `op` | `exec`, `read`, `write`, `connect`, `probe`, or null when BIND could not be parsed |
| `status` | `ok`, `exited`, `signaled`, `timeout`, `cancelled` or `error` |
| `exit_code` | Integer 0–255 for `exited`, otherwise null |
| `signal` | Positive Linux signal number for `signaled`, otherwise null. Host maps it to `128 + signal` |
| `effects` | `none` for a proven no-effect outcome, otherwise `possible`. A probe always uses `none` |
| `error` | Null except for `error`; then exactly `kind`, `errno`, `syscall`. Kind is one of the tokens below; errno is a positive Linux errno or null; syscall is the nonempty ASCII name of the failed syscall or null |
| `cleanup` | Null if containment was not attempted. Otherwise exactly `verified` (boolean) and `survivors` (nonnegative integer, or null when unknown). A verified result requires zero survivors. Required for `timeout` and `cancelled`, including a pre-header cancellation (verified, zero) |
| `probe` | Null except for a successful probe. Exactly `uid`, `gid` (effective u32), `groups` (sorted unique u32 array of non-null integers that includes `gid`, the effective group set), `no_new_privs` (boolean), `arch` (`amd64` or `arm64`) and `release` (kernel release, diagnostic only, UTF-8 with replacement; both decoders turn an unpaired escaped surrogate into U+FFFD, and the shared vectors pin the decoded value) |

Known kinds are `badheader`, `protocol`, `instance_mismatch`,
`usernotsupported`, `cwd`, `notfound`, `noexec`, `exec`, `file`,
`isdir`, `toolarge`, `deadline`, `launch_unknown`, `internal`.
`ok` is for read/write/probe only. `exited` and `signaled` are for
exec/connect only and require STARTED. Read/write `ok` also requires
STARTED; write `ok` requires that the host sent END. `timeout` is for the exec command deadline or the
read/write file deadline. Other operation budget overruns give
`error/deadline` with the containment outcome. User error, instance mismatch
and malformed BIND/HEADER are `effects=none`; after a valid complete
HEADER, effects remain possible unless the launcher can prove otherwise.
After STARTED nothing can prove that, so `effects=none` after STARTED is
an inconsistent RESULT. So is `ok`, `exited`, `signaled` or `timeout`
before the host attempted the final HEADER fragment. The host treats
either as a protocol failure: it fences (7.6) and never replays, whatever
output it has already observed.

### 5.5 State machine and credit

1. The launcher sends HELLO before reading BIND. The host verifies the
   observed instance against its recorded binding (12.6) before sending
   BIND. The launcher independently compares INSTANCE to its local value.
   For an initial probe only, the host may use the instance just observed
   in HELLO, do a read-only probe and complete the before/after API checks
   in 12.6. The launcher verifies the user and `no_new_privs` in stage 1
   before sending READY. BIND failure emits RESULT without READY.
2. Only after READY may the host send HEADER; in particular, paths, argv,
   environment values and application bytes stay on the host until user
   verification. No operation can have an effect before the full valid
   HEADER. A valid HEADER starts execution, one file operation or a
   read-only probe. Probe allows no input frames except CANCEL and emits
   only RESULT after READY. Other modes may emit RESULT without STARTED
   (setup error, cancellation or a read cap exceeded by the initial stat).
3. After STARTED, exec allows DATA/END and OUT/ERR, write allows DATA/END,
   read emits DATA, and connect allows DATA/RESIZE and emits OUT. In
   exec/write END occurs once and closes the child's input or completes the
   file only after the queued DATA has been consumed. Connect has no END.
   Terminal EOF at the host sends CANCEL; terminal control characters are
   ordinary DATA. OUT, ERR, DATA and CREDIT frames are illegal before STARTED.
4. CANCEL can be sent instead of the next host frame once HELLO arrives;
   after CANCEL no further host frames are legal. A timeout waiting for
   HELLO closes the session and returns the pre-dispatch `no_response`
   failure. EOF before RESULT at a frame boundary is host loss and
   initiates cancellation. EOF mid-frame
   is malformed during BIND/HEADER and a protocol fault after HEADER.
   Wrong frame order, type, length, fields or trailing data in BIND/HEADER
   gives a single `error/badheader` with `effects=none` if writable. Stop
   parsing the request. Violations after the validated HEADER trigger
   containment and `error/protocol`, with possible effects. When the
   host detects a protocol violation, it stops operational writes and
   follows 7.6. RESULT is the last launcher frame. The host stops sending
   when RESULT arrives. The launcher can discard input already in flight
   during termination. It closes stdout and exits with status 0 once
   RESULT is flushed. The host allows at most 2 s to drain stdout and
   check the exit status. A complete, consistent operation RESULT stays
   definitive when a concurrent input write fails or the transport loses
   its acknowledgement. Log a lost acknowledgement if the drain times
   out, the stdout read fails, or the exit status is unavailable.
   Contradictory bytes or a nonzero launcher status are integrity
   failures and prevent replay.

For exec, write and connect, the launcher sends initial CREDIT of
4,194,304 bytes immediately after STARTED. The host subtracts each DATA
payload from its available credit before sending and never has more than
that window outstanding. The launcher reserves a window-sized byte
queue and accounts for accepted but unconsumed bytes, including a partial
write. Replenish credit when bytes are consumed, or discarded if an exec
child closes stdin. Writes that fail in file mode end with a typed error;
never report discarded file bytes as written. The frame reader never
blocks on child/file writes. Read and write loops are independent, and
RESIZE is coalesced to the latest value. Bound outstanding output to two
data frames on the launcher, prioritize control frames between complete
frames and continuously drain output on the host. Send CREDIT before
waiting for output space when pending consumption would exhaust host
credit. A serialized host writer gives CANCEL priority immediately after
any partially sent frame and discards queued unsent DATA. If cancellation
arrives while a HEADER is partially sent, the host ends its input instead
(a v5 half-close, otherwise closing the stream). An incomplete HEADER can
never start an operation, so this is provably effect-free and needs no
fence even when no RESULT follows; a launcher that sees it answers
`error/badheader` with `effects=none`. Fragment writes are never
interrupted, so cancellation takes effect between fragments. A blocked or
ambiguous write aborts the session and triggers the decision in 7.6
rather than attempting to splice or replay a frame.

### 5.6 Deadlines and probe

- Host connection/HELLO uses `connect_timeout_s`; launcher starts a 30 s
  BIND/READY budget on startup and a fresh 30 s HEADER budget when it
  queues READY. The host allows at most 30 s for each corresponding
  protocol phase. Expiry closes a partial request without starting an
  operation. The launcher must supervise setup even if a lookup or
  stage-1 setup stalls: stage 0 resolves the identity aside while the
  setup budget, CANCEL and signals stay in force, and bounds handing the
  binding to stage 1 by the same deadline. A late lookup finds the
  session ended, without READY or stage 1. A select with several ready
  cases takes any of them, so the lookup answer or stage 1's verification
  can be taken while the deadline or a CANCEL is also ready. Stage 0
  therefore checks at each setup step: when the lookup answers (so
  termination and the deadline also come before an identity error), after
  stage 1's pipes and terminal are prepared and immediately before the
  spawn call, and before it queues READY. A pending CANCEL, cancelling
  signal or out-of-order frame ends the session first, then a setup
  deadline that has passed by the clock. A refusal at the spawn closes
  the prepared descriptors. Stage 1 exists once the spawn call is made;
  nothing else runs between the last check and that call.
- READY is committed when stage 0's writer starts writing it. The writer
  starts it only before the setup deadline and drops it unwritten at or
  after it. Until it starts, READY can be withdrawn: at the setup
  deadline stage 0 withdraws an unstarted READY and ends the session with
  `deadline` (a pending CANCEL, signal or frame first), and a session
  that ends for any other reason before READY starts never sends it. The
  host then reads HELLO followed directly by RESULT. Neither transition
  happens after the setup budget has expired.
- The host derives BUDGET_MS from the remaining claim lifetime (for all
  modes) and, for files, the smaller of that and `file_timeout_s` plus
  1 s per rounded-up MiB (write contents for write, LIMIT for read). Use a
  monotonic clock and subtract the 20 s termination reserve and outstanding
  setup budget from the claim lifetime. Fail before HEADER if the result is
  nonpositive. Floor that budget to integer milliseconds; round a positive
  command timeout up to integer milliseconds. The timeout is compared with
  the wire limit in seconds before it is converted, so a finite value too
  large to convert is handled like infinity. An unbounded claim lifetime
  saturates BUDGET_MS at the wire limit. Exec's explicit command
  deadline must fit strictly inside BUDGET_MS; reject an incompatible
  timeout before dispatch with `TransportError` kind `lifetime_exceeded`.
  That includes a timeout at or above the wire limit (`MAX_DURATION_MS`,
  any larger finite value, or infinity), which is rejected before the
  HEADER is encoded.
  BUDGET_MS reserves 2 s per HEADER fragment. A silent exec
  without a timeout may live until the hard budget. Silence by itself
  during execution is no proof of failure.
- For each transport fragment the host allows at most 2 s for its write
  (including a WriteStdin RPC response). Every write is bounded by the
  smaller of `Transport.max_fragment` and 256 KiB plus the 5-byte frame
  head. A transport limit below 4 KiB plus 5 bytes is a configuration
  error because BIND must fit in one write at its maximum size.
  HEADER can span fragments. DATA payloads are at most 256 KiB or
  `Transport.max_fragment - 5` bytes, whichever is smaller. The
  maximum-size write needs about 128 KiB/s of throughput. The host waits
  through the operation deadline (the command timeout when exec has one,
  otherwise BUDGET_MS) plus the 20 s termination reserve. At the
  deadline the host stops sending DATA and END and cancels. On external
  cancellation or a host deadline, reserve up to 2 s for an in-flight
  fragment, 2 s for CANCEL, 5 s for TERM, 5 s for kill/verification and
  2 s for final acknowledgement, with 4 s scheduling margin. A failed
  control write goes directly to 7.6. Stage 0 enforces the launcher
  budgets independently, including stalled read/write, and emits a typed
  outcome when it can. If the launcher itself cannot send a final result
  within the reserve or disappears, the host treats containment as
  unverified.
- `sample_init` performs a probe with the configured user and workdir.
  Probe verifies the credentials and `no_new_privs` in the same stage-1
  path as other modes; HEADER makes it chdir as the target and return
  the effective identity. It never launches a task program or opens a
  caller file. The host checks the profile requirements in section 14.
  `connection()` uses the same proof before exporting a handle and
  repeats the user check at the eventual CLI session.
- Intentional Docker differences include unknown-user handling, rejection of
  passwd-less UIDs, finite claim/request deadlines and bounded
  containment. Trialpool uses the same typed outcomes on both transports.

## 6. Users and identity

Resolve on every BIND, using the container's `/etc/passwd` and `/etc/group`
files. Exact account name wins over a numeric lookup. Otherwise an ASCII
decimal UID must map to a passwd entry. NSS-only users, unknown names,
passwd-less UIDs and an unestablishable account group set are unsupported.
For an explicit account use its passwd UID/GID and supplementary gids for
that name from the group file, plus `TRIALPOOL_EXTRA_GIDS` (the Pod's
`supplementalGroups` and `fsGroup`, which Kubernetes adds to the
container's initial process and the trusted template lists), as a set of
distinct gids. Group sets are compared as the effective group set: the
effective GID plus the supplementary list, sorted and unique. Runtimes
differ on whether the supplementary list repeats the primary GID, and
that difference grants nothing. For an absent
user preserve all inherited UID/GID triples, supplementary groups and the
inherited environment. Driver substitutes `default_user` before BIND when
configured. Refuse explicit user strings that cannot be represented by
USER within the BIND bounds with the same unsupported-user exception.

Stage 0 starts stage 1 with `setgroups`, `setresgid`, `setresuid` (in that
order via Go `SysProcAttr.Credential`) when necessary and permitted. For a
named or numeric account the shortcut requires every real/effective/saved
UID and GID and the normalized supplementary groups to match. Reapply
credentials where permitted even for a matching UID with different groups.
Stage 1 checks the triples and group set before READY. Lack of authority,
a mismatch or a failed required privilege restriction gives
`usernotsupported`. A broken status channel or dead launcher is
infrastructure failure. For all four public methods, unsupported explicit
users raise `SandboxUserUnsupportedError` naming the requested user,
before exec, file open, terminal attachment or caller application-data
transfer. The same error fails `sample_init` for an unenforceable default.
Actual access errors once the identity is established remain permission
errors. Inspect's unknown-user conformance check accepts this mapping.

Stage 1 locks the OS thread that performs the checks and eventual
`execve`. When required set `PR_SET_NO_NEW_PRIVS` on that thread and verify
with `PR_GET_NO_NEW_PRIVS` before READY. Run all caller-controlled file
syscalls, chdir and exec on that thread under the verified credentials.
Only a profile that permits privilege elevation can disable the flag for
non-root callers. For an explicit account set HOME from passwd. Apply
caller ENV last, then use its PATH for executable lookup; an absent PATH
uses `/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin`.

## 7. exec

### 7.1 Launch

Stage 0 marks itself a child subreaper before spawning stage 1. Stage 1 is
the same static binary, started by its absolute path with a fixed internal
subcommand. It receives the validated operation through an inherited
private pipe after READY; caller data never goes in intermediary argv or
env. A separate inherited close-on-exec status pipe carries length-delimited
typed records. Stage 1 uses a new session and process group, separate from
stage 0. Configure SIGKILL as its parent-death signal from a locked stage-0
OS thread and check the parent fingerprint after credential changes
(Linux can clear the signal on a credential transition). Reestablish and
recheck where necessary. Neither parent death nor the group is the
containment proof.

The status pipe uses the section 5.2 frame prefix with private record types
`1` (credentials verified, empty), `2` (file open, empty), `3` (exec
attempt, empty), `4` (error, JSON object with the three wire error keys),
and `5` (done, empty for file I/O and the exact RESULT probe object for a
probe). A file success requires record 5 after EOF for read or successful
close for write; a missing completion record never implies file success.
Record 1 precedes READY. Stage 1 then changes to the chosen cwd as the
target user. For a command containing `/`, use the path as given; otherwise
try PATH entries in order, skipping ENOENT and ENOTDIR and remembering
EACCES. Stage 1 reports the actual syscall failure before exit. Immediately
before attempting `execve` it writes record 3; a failed final `execve`
writes record 4. For PATH search, intermediate syscall failures are kept
locally until resolution is exhausted and record 4 is terminal.

EOF before the required readiness or launch/open record is a setup
failure. For exec, attempt plus EOF without a terminal error permits
STARTED and forwarding, but only establishes that the exec boundary may
have been crossed. Stage 1 could die in the interval before the syscall.
An ordinary exit from this state is the command's exit; stage 1 never
exits normally in that interval without writing an error record.
If it dies by signal without independent post-exec evidence (command
output or a verified changed executable for that same process), report
`launch_unknown` and run containment. Never infer a safe replay from a
missing or even observed STARTED. File STARTED follows the typed open
record and the probe has no STARTED.

Stage 1 names its task `tp/stage1` (`PR_SET_NAME`) at startup. `execve`
replaces the name with the executable's basename, which never contains
`/`, only after its point of no return. The supervisor reads the name of
the exited, still unreaped leader, so a changed name is the "verified
changed executable" evidence above.

The host's diagnostics in failed results take the forms
`trialpool: cannot change directory to DIR: REASON`,
`trialpool: PROGRAM: command not found` and
`trialpool: cannot execute PROGRAM: REASON`, where REASON is the Linux
`strerror` text for the reported errno.

| Launcher result | Inspect result |
| --- | --- |
| `cwd` with ENOENT or ENOTDIR | Failed `ExecResult` with 127 and a diagnostic naming the directory |
| `cwd` with EACCES or EPERM | `PermissionError` |
| `cwd` with another errno | Failed `ExecResult` with 126 and a diagnostic |
| `notfound` | Failed `ExecResult` with 127 and a diagnostic naming the executable |
| `noexec` (EACCES or EPERM from exec) | `PermissionError` |
| `exec` (ENOEXEC, E2BIG or another errno) | Failed `ExecResult` with 126 and the errno diagnostic |
| `usernotsupported` | `SandboxUserUnsupportedError` |
| Protocol, launch infrastructure or binding failure | `TransportError` (an Inspect `SandboxUnavailableError`) |

### 7.2 Input and output

Both transports use the same credit window and cancellation rules in 5.5.
Stage 0 multiplexes pipe stdout and stderr while forwarding DATA under
credit. Closing child stdin early discards remaining exec input. Never
wait on a child stdin write in the frame reader. An END sent after STARTED
with no DATA represents empty stdin.

### 7.3 Completion

After an ordinary command exit, drain the output pipes until EOF or 2 s,
then send RESULT. As with Docker, background processes can remain after a
normal exit. The timeout/cancel containment below applies to an operation
that is interrupted, including cancellation during this drain window.
Scorer isolation must hold even if a previous command left a process
running. Normal exit codes 124, 137 and 143 remain ordinary exit codes.

### 7.4 Timeout and process identity

Stage 0 catches TERM, INT and HUP and treats them as cancellation; it
catches SIGPIPE so a closed host reader cannot kill it before cleanup.
Use caught dispositions (`signal.Notify` in Go), not inherited ignores;
stage 1 restores default dispositions and the appropriate signal mask for
the executed program. Stage 0 never targets its own group.

1. Send TERM to the stage-1 group while the unreaped group leader anchors
   its identity. Also TERM verified escaped descendants. Allow up to 5 s
   for exit. A process tree walk starts from stage 0 and uses PID plus
   `/proc/<pid>/stat` start time; reread the parent chain and start time
   after opening each pidfd, then signal with `pidfd_send_signal`. Skip
   vanished processes only after confirming they disappeared.
2. Stop and kill remaining descendants with repeated scans and
   SIGSTOP/SIGKILL, including adopted children. On kernels missing pidfds,
   signal an anchored group or a kernel-confirmed direct child only.
   Confirm direct child identity with `waitid(P_PID, ..., WEXITED|WNOHANG|WNOWAIT)`
   and hold its PID unreaped through the signal. For escaped descendants
   first terminate their confirmed ancestors and let the subreaper adopt
   them, then repeat using the same direct-child check. Never signal
   an unverified numeric PID merely because it appeared in a scan.
3. Kill and reap within a further 5 s. Maintain a single wait owner.
   Verify the subreaper has no children (`waitid(P_ALL)` reports ECHILD)
   and the final complete /proc traversal finds no live descendants.
   An incomplete traversal, failed verification, unresolved signal error
   or surviving process is containment unverified. Report the known
   survivor count or null if unknown. A killed process can take a moment
   to become reapable, so the reap and ECHILD check repeat until the step
   deadline, or at least 500 ms. A zombie leader whose other threads have
   not been released is still live: read `Threads:` from
   `/proc/<pid>/status`, which gVisor reports even where it hides
   `/proc/<pid>/task` of a zombie leader. A read failure other than the
   process being gone counts as live. The launcher writes the reason for
   an unverified outcome to its diagnostic stderr.

Only a verified `timeout` from the exec command timer gives
`SandboxTimeoutError(reason="command", truncated_output=...)`. A deadline
or timeout with unverified cleanup is infrastructure failure.

### 7.5 Cancellation

CANCEL, pre-result stdin EOF or a caught cancellation signal runs 7.4.
Inside a shielded host scope, request cancellation and wait for the
terminal result within section 5.6's reserve before closing the transport.
After verified cancelling cleanup propagate the caller's cancellation.
Wherever the caller's cancellation lands, including during a stalled write
after which no CANCEL can follow a partial frame, the host assesses the
session before propagating it, so a possibly dispatched operation without
a definitive RESULT fences under 7.6.
On pod-exec websocket loss, stdin EOF may reach the launcher, but the host
cannot assume it did. On router stream teardown sandboxd sends SIGKILL to
the launcher's group, walks /proc descendants and attempts to kill the
launcher PID (`killProcessTree`). That is best-effort even on Linux, and
group delivery may miss grandchildren on gVisor. It supplies no verified
cleanup acknowledgement. Trialpool does not use group-directed
`SendSignal` as proof of cleanup.

### 7.6 Unverified containment

Mark an environment unhealthy, reject further calls and close its other
sessions if a possibly dispatched operation lacks a valid RESULT, or any
reported cleanup is unverified. Surface and record infrastructure failure
(`containment_unverified`), including when caller cancellation initiated the
path. Immediately start shielded, UID-preconditioned claim retirement
(12.5) and check that the bound Pod UID disappears. Hold the failure until
delete is accepted or the 30 s recovery budget ends. This path runs even
with `--no-sandbox-cleanup`. If the API is unreachable, keep the environment
fenced, record pending retirement for GC where the API is reachable, and
let the controller's hard lifecycle expiry bound the remaining exposure.
A definitive no-effect response only fences the environment if it also
reports binding, integrity or infrastructure failure. Any launcher
protocol violation, integrity failure (an inconsistent RESULT, bytes
after RESULT, a nonzero launcher status), or instance mismatch fences the
environment even before dispatch. The host checks for reader faults
before advancing a protocol phase and after each writer checkpoint. On a
protocol violation after possible dispatch, the host attempts bounded
CANCEL and drains through RESULT if framing still permits it, then
fences the environment.

### 7.7 Output limits and decoding

Keep the last `MAX_EXEC_OUTPUT_SIZE` bytes per stream, reading the Inspect
override at each call. Continue draining after overflow and count it.
Control frames do not count toward the cap. Decode command output once
using UTF-8 with replacement. Connect forwards PTY bytes without decoding
or tail truncation.

### 7.8 Concurrency

A per-process semaphore (`exec_concurrency`) bounds open sessions. Waiting
for a slot does not count against the command timeout, but the holder and
claim lifetime must still permit dispatch. Configurations with the same
`exec_concurrency` share one semaphore per event loop. Every session counts,
so Inspect's `concurrency` argument to `exec` selects nothing.

## 8. File operations

Stage 1 performs file operations under the verified identity. Absolute
paths are used directly; relative paths resolve from WORKDIR. The kernel
checks every directory and symlink target. The privileged supervisor never
opens the caller's path.

- **Read.** Open with `O_RDONLY|O_NONBLOCK|O_NOCTTY|O_CLOEXEC`, clear
  O_NONBLOCK and fstat. Classify a directory and a regular file exceeding
  LIMIT before STARTED. Otherwise stream at most LIMIT bytes and attempt
  one further byte. If present, discard that byte and return
  `error/toolarge`. A read stalled on a FIFO/device is supervised by the
  file budget in 5.6. Independently cap host buffering at LIMIT. If a peer
  sends excess, discard it, attempt bounded cancellation, and drain
  control through RESULT within the 20 s reserve. A valid typed toolarge
  becomes Inspect's exact size exception; excess DATA itself is a
  protocol violation even if followed by a toolarge result. For text,
  decode strict UTF-8 after success without translating CRLF.
- **Write.** Prepare missing parents one at a time as the user with
  `mkdir(0777)` subject to umask. An existing directory is fine. Open with
  `O_WRONLY|O_CREAT|O_TRUNC|O_NOCTTY|O_CLOEXEC|O_NONBLOCK` and mode 0666
  subject to umask, then clear O_NONBLOCK. A FIFO with no reader returns
  ENXIO. After STARTED, write bytes in order; on END report close errors
  as well as write errors. The stage-1 worker can block independently
  without blocking the frame reader. The file budget supervises opening,
  writing, closing and stalled input. On interruption the file can be
  absent, partially written or fully written; never automatically retry it.
- **Lost worker.** A file worker that ends without its final record, for
  example when it is killed, gives `error/internal` with possible effects
  and containment as soon as its exit is seen. `timeout` only ever means
  the file budget expired. An unexplained worker exit before STARTED also
  reports possible effects, because the open may already have acted on a
  FIFO or device.

| Launcher result | Inspect exception |
| --- | --- |
| ENOENT | `FileNotFoundError` |
| EACCES or EPERM | `PermissionError` |
| `isdir` or EISDIR | `IsADirectoryError` |
| ENOTDIR | `NotADirectoryError` |
| Other file errno (including ENXIO, ENOSPC and EROFS) | `OSError(errno, strerror, path)` |
| `toolarge` | `OutputLimitExceededError(MAX_READ_FILE_SIZE_STR, None)` |
| `usernotsupported` | `SandboxUserUnsupportedError` |
| ETIMEDOUT from a file syscall | Plain `OSError(errno, strerror, path)`, never `TimeoutError` |
| File deadline and verified cleanup | `TimeoutError` |
| Launcher, protocol, binding, or containment failure | `TransportError` |

Use `OSError(errno, strerror, path)` for errno mappings, preserving the
original caller path and Python's resulting subclass. The one exception
is ETIMEDOUT: Python would make it `TimeoutError`, which only the file
deadline raises, so it stays a plain `OSError` with the same errno,
message and path. Map the Linux errno
to the host's by symbolic name (ELOOP is 40 on Linux and 62 on macOS), so
the subclass is right on any driver host; a name the host lacks gives a
plain `OSError` with the Linux number and message.

## 9. Pod-exec transport

Open an aiohttp websocket with
`protocols=("v5.channel.k8s.io", "v4.channel.k8s.io")`; validate the
selected protocol before sending anything. Take the kubeconfig
credentials (including exec plugin credentials) afresh before each
upgrade, as described below. Use the kubeconfig CA, client certificate,
certificate verification and `tls-server-name` settings. An HTTP 401
permits one upgrade with replaced credentials. Redirects are never
followed, including on the upgrade, where aiohttp offers no option to
stop them.

The proxy is the cluster's `proxy-url`, otherwise `HTTPS_PROXY` or
`HTTP_PROXY` (upper case first) for the server's scheme, unless
`NO_PROXY` exempts the server, as Go's `http.ProxyFromEnvironment`
decides: `*`, IP addresses, CIDR ranges and domain suffixes (a leading
`.` or `*.` matches subdomains only), each with an optional port.
`localhost` and loopback addresses are never proxied, and a value without
a scheme means `http://`. Go refuses `HTTP_PROXY` for an `http://` server
when `REQUEST_METHOD` is set (a CGI environment), even if `NO_PROXY`
would exempt it; Trialpool raises `ConfigurationError` there.
`tests/vectors/proxy_env.json` records what Go 1.27.4's
`http.ProxyFromEnvironment` answers for 69 environments; the launcher
suite checks the file against Go and the unit suite checks Trialpool
against the file. One difference is deliberate: a proxy variable that
does not parse as a URL is a `ConfigurationError`, where Go would ignore
it and connect directly. Only `http://` proxies are supported: aiohttp
would apply the cluster's CA, client certificate and verification
settings to an `https://` proxy connection as well, so an `https://` or
`socks5://` proxy is a `ConfigurationError`. A plain `http://` API
server is reached only directly. Through a proxy, aiohttp would send
the request, credentials included, to the proxy itself instead of a
tunnel, so an `http://` server that gets a proxy is a
`ConfigurationError`; exempt it with `NO_PROXY` or use `https://`.
Messages name a proxy by scheme, host and port only, never its user,
password, path or query. aiohttp's own proxy and netrc lookups are off.

Send the verified container name and `stdin=true&stdout=true&stderr=true&tty=false`.
Encode `launcher_path` and `serve` as two separate `command` query values.
Before BIND and before HEADER apply 12.6, even on a reconnect. Write
channel 0 in at most 256 KiB fragments and concurrently drain channels 1
and 2. Channel 1 contains TPL/1 bytes; channel 2 is launcher diagnostics.
Channel 3 is a Kubernetes `metav1.Status`. `status=Success` is launcher
success. For `status=Failure`, `reason=NonZeroExitCode` and a
`details.causes` entry with `reason=ExitCode` and a decimal `message`
carry the launcher's nonzero exit. Treat other channel 3 failures as
transport faults. A command exit comes from TPL/1 RESULT. Neither v4
nor v5 needs a remote half-close. No port-forward or daemon is used.

Implementation (`trialpool/transport/podexec.py`, `trialpool/kube.py`):

- The kubeconfig context is resolved once (`KUBECONFIG`, a list of files,
  then `~/.kube/config`), and its credentials are loaded then, so a
  broken plugin, token file or key is a `ConfigurationError`. Each request
  takes one snapshot: the `Authorization` value and the TLS settings,
  client certificate included, published together, so a request never
  pairs a new token with an old certificate or the reverse. Connections
  are pooled per TLS settings. Static credentials are read again for
  each request (a token file rotates; surrounding whitespace is dropped).
  A token must be visible ASCII, which a header can carry, and an
  encrypted client key is refused, since no password prompt is possible.
- Exec plugins run as client-go runs them, with these rules. The entry
  is validated when the context is resolved: `apiVersion`
  `client.authentication.k8s.io/v1` or `v1beta1`, a command, string
  `args`, name and value `env` entries, `installHint` and
  `provideClusterInfo`. A relative command that contains `/` is resolved
  against the directory of the kubeconfig file that defines it. A plugin
  never gets a terminal: standard input is empty, `spec.interactive` is
  false and it runs in a session of its own, so `interactiveMode: Always`
  is a `ConfigurationError`. `KUBERNETES_EXEC_INFO` carries the
  ExecCredential spec, with `spec.cluster` when `provideClusterInfo` is
  set: the server, `tls-server-name`, `insecure-skip-tls-verify`, the CA
  as `certificate-authority-data`, `proxy-url`, `disable-compression` and
  the `client.authentication.k8s.io/exec` extension as `config`. A run
  may take 120 s and write 1 MiB; the error keeps the last 4 KiB of
  standard error and the install hint when the command is missing. At
  the time limit, or when the access closes, a plugin still running is
  killed with its whole session.
- The answer must be an ExecCredential of the requested `apiVersion`
  with a `status` object holding a token, a client certificate and key,
  or both. A certificate needs its key and the reverse, and a certificate
  needs an `https://` server. `expirationTimestamp` must be RFC 3339. An
  exec credential of any type is reused until its expiry passes, and one
  without an expiry until the server answers 401 to the snapshot that
  carried it. Concurrent refusals share one run, a run outlives a caller
  that stops waiting, and a refusal of a snapshot that a newer one has
  already replaced needs no run. The snapshot a run replaces is never
  handed out again, even if the run fails, so a failed run sends nothing.
- A kubeconfig user that combines an exec plugin with a token, token
  file, client certificate or key, basic credentials or an auth provider
  is a `ConfigurationError`: kubectl would use those and the Python
  client the plugin. Impersonation (`as`, `as-uid`, `as-groups`,
  `as-user-extra`) is refused as well.
- The HTTP session never sends a request a second time by itself. aiohttp
  repeats GET, PUT and DELETE once when the connection closes before an
  answer, which would start a second launcher or turn a stored write
  into a conflict; that retry is off.
- A refusal before the upgrade (any HTTP status other than 101), an
  unreachable server or proxy, and a credential failure raise
  `TransportStartError`: nothing reached the container. The error is
  typed for section 13. A 401 after the one refresh and a 403 are
  terminal `authorization` failures; 400, 404 and 410 are terminal
  `binding` failures, because the pod or container can no longer run
  sessions; 408, 429 and 5xx are retryable `connect` failures; any other
  status is a terminal `connect` failure. An unreachable server or proxy
  and a credential failure are retryable `connect` failures; a server
  certificate that does not verify is a terminal one. A redirect
  is refused before a second request and classified by its status, as a
  terminal `connect` failure. A proxy that answers the CONNECT request
  with an error is a `connect` failure: retryable for 408, 429 and 5xx,
  terminal otherwise, 407 included. Once the request may have been
  sent, a connection that ends without a status line, or any other
  client failure, leaves the start unknown (section 13), as does a
  failure after the server switched protocols, including a subprotocol
  that was not offered.
- One websocket message carries one host fragment on channel 0. Empty
  messages on channels 1 to 3 announce the channels and are ignored. Text
  messages, other channels, an empty message, a message of 4 MiB or more
  and a status larger than 64 KiB are stream faults: output ends and
  `wait()` raises.
- Channel 3 bytes are joined until the stream closes and parsed once; two
  statuses do not parse. `ExitCode` must be a decimal integer from 1 to
  2^31 - 1 without a sign or leading zero.
- Output read ahead of the session core is bounded. The queues hold at
  most 4 MiB; a message that would take them past it waits unread until
  the core catches up, so at most one more message, under 4 MiB, is held,
  apart from aiohttp's and the socket's buffers. A waiting message is
  held once: its payload is copied out only when it is queued, and the
  message is released then. Channel 3 has its own 64 KiB allowance,
  checked before a message is kept.
- Silent sessions send a websocket ping after 30 s without traffic; no pong
  within 15 s ends the stream. `abort()` waits at most 1 s for the closing
  handshake.

## 10. Sandbox-router transport

### 10.1 Deployment and sandboxd authentication

Inject both binaries following sandboxd topology B. Use
`--grpc-port=<router.grpc_port>` and `--root-dir=/.trialpool-router`, a
trusted existing directory provisioned by the template and independent of
WORKDIR. `Start` sets `config.cwd` to this exact path. Validate the
daemon flags, directory and sandbox ingress port on the template and
live pod. The unused REST listener uses a distinct port and has no
ingress allow rule. The renderer chooses 8080 for REST, or 8081 if
`router.grpc_port=8080`.
Use exactly one sandboxd task container per router Pod. Its container
name must match the configured environment's selected container; the
router sends TCP traffic to a Pod port and cannot select a container.

Use a stable sandboxd authentication token per Pod. The driver and a
digest-pinned trusted init container have the same deployment seed (32
random bytes, unpadded base64url in the driver's `sandboxd_token_env`).
The init container alone mounts the seed Secret. Both compute the token
as unpadded base64url of HMAC-SHA256 over
`UTF-8("trialpool/sandboxd/v1") || 0x00 || UTF-8(Pod UID) || 0x00 ||
UTF-8(container name)`, using the decoded seed as key. Init publishes
only the lowercase hexadecimal SHA-256 digest of the resulting ASCII token on a read-only
task mount. Bootstrap passes that digest in `--auth-token-sha256`.
Use `restartPolicy: Never` and prohibit container restart overrides.
Additionally, before starting sandboxd the bootstrap exclusively creates
a sentinel in a dedicated Pod-lifetime `emptyDir` protected from the
agent. Subsequent boots in the same Pod cannot start sandboxd. This
prevents follow-up RPCs with an old PID from reaching a new daemon in
the same Pod. On Pod replacement the old token fails on the new Pod
even if the Sandbox UID and a process ID are reused. Rotate the
deployment seed by starting fresh pools under a new deployment revision
and draining old sessions before removing the old seed.

Sandbox Pods accept ingress only from selected router Pods on the
configured gRPC port. Hardened router pods use `--cache-enabled=true`,
`--authz-mode=scoped-token`, a v2 verification key set and the cache
`/readyz` gate. The driver needs API reads for verified ownership and
never sends `x-sandbox-pod-ip` or `x-sandbox-uid`.

### 10.2 Endpoints, authorization and renewal

| Mode | Endpoint |
| --- | --- |
| `tunnel` | Use the SDK's `SandboxdRouterTunnelConnectionConfig` Service tunnel semantics: `kubectl --context CTX -n NS port-forward --address 127.0.0.1 svc/sandbox-router-svc :8080`. Own the process, resolved kubeconfig and chosen local port, and use a raw `grpc.aio` h2c channel to loopback. Use SDK generated stubs. Do not use its cached credential interceptor. Keep the tunnel and channel open while any operation is live. |
| `service` | Use `sandbox-router-svc.<router_namespace>.svc.<cluster_domain>:8080` for h2c. For `tls=true`, enable `--https-bind-address=:8443` and the Service's distinct 8443 port. Use the Service DNS name for authority/SNI and certificate verification, or the configured `tls_server_name` for all three. Use the configured CA bundle or system trust. |
| `gateway` | Use a Gateway API HTTPS listener (port `gateway_port`, default 443) with TLS termination and hostname/certificate for `tls_server_name`. Use an attached `GRPCRoute` for that hostname, with a backend ref to the router Service's port 8080 marked `appProtocol: kubernetes.io/h2c`. Deploy in the same namespace as the Service, with the listener, route and backend acceptance verified. Require a Gateway implementation that preserves HTTP/2 and gRPC trailers on the h2c hop. Dial a valid IP or hostname from the programmed Gateway status, using `tls_server_name` for authority, SNI and verification with the configured CA or system trust. Default `gateway_namespace` to `router_namespace`. |

Use one raw channel per endpoint/tunnel generation, disable gRPC retries
and configure no proxy request/stream retries, buffering, hedging or
timeout shorter than section 10.3. Verify the effective Gateway route and
Service listener, not just the address, before allocation. For h2c modes,
only the trusted cluster network or kube-authenticated tunnel carries
credentials. The transport pins a resolved kubeconfig context/cluster
for the run.

Every RPC has `x-sandbox-id`, `x-sandbox-namespace`, `x-sandbox-port`
(from `router.grpc_port`) and its per-Pod `x-sandboxd-token`. Router
authentication, when enabled, uses `authorization: Bearer ...`;
the router strips it before forwarding. Sign scoped v2 tokens using
Python's `cryptography.hazmat.primitives.asymmetric.ed25519.Ed25519PrivateKey`
(`cryptography==51.0.1` is the first router compatibility fixture pin).
`dev/check-router-tokens.sh` is the fixture oracle, built against the
pinned router at `6e91e34a435c`: its `ScopedTokenAuthorizer` must accept
each driver-minted vector token for exactly its target, in the token's
last valid second too, and refuse it at expiry, under another key ID and
for any other Sandbox name, UID, namespace, port, path or method; and
each payload must equal, byte for byte apart from `exp`, what
`authz.MintScopedTokenV2` writes for the same target. The signer takes a 32-byte raw
Ed25519 seed from `signing_key_env` (unpadded base64url) and a configured
`kid`. For each RPC path mint claims `ns`, `name`, `uid` (verified
Sandbox UID), `port`, `method="POST"`, `path` (the full
`/process.v1.ProcessService/<RPC>` path) and `exp` (now plus 60 s, as
integer Unix seconds). Compact UTF-8 JSON is base64url-encoded unpadded
to `p`; sign ASCII `agent-sandbox/scoped-token/v2.<kid>.<p>` and send
`v2.<kid>.<p>.<base64url-unpadded-signature>`. Declare the signer as a
direct dependency and pin its tested version when adding the router
runtime. Preflight matches the configured public key against the deployed
verification set. The driver and router clocks must be synchronized.

Mint per call for the unary-stream Start and each unary follow-up.
Credentials attach with initial metadata; a running Start is
authenticated once. Crossing token expiry neither restarts that stream
nor closes the channel; a later WriteStdin (including CANCEL) carries a
fresh token for its own path. The same rule applies to any diagnostic
SendSignal/ResizeTTY tests; the runtime does not use those methods for
TPL/1. With `auth=bearer` read the configured token source at each RPC;
use it with `tokenreview`. Missing/expired credentials on an ordinary RPC
are terminal after any explicitly proven pre-dispatch refresh path.
`auth=none` is permitted only with the explicit `kind-test` profile on a
verified isolated disposable kind cluster, for tunnel or Service mode.
Sandboxd authentication is still mandatory. Credentials never enter
connection records, logs, URLs or launcher headers.

After adoption, the router's cache may lack the namespace/name-to-UID
index. Before exposing the environment run a read-only launcher probe
via the chosen router mode. Use exponential backoff (100 ms doubling to
1 s) within the smaller of the remaining ready deadline and
`connect_timeout_s`. Retry only that effects-free probe on
`Unavailable` or `PermissionDenied` while the independent API binding and
credential preflight are valid; the pin gives the same denial for a miss
and an unauthorized scope. Reverify UID and pod on every poll. Treat
`Unauthenticated`, bad keys or target replacement as terminal. On
exhaustion report `router_readiness_denied` or `router_unavailable` as a
bind-phase infrastructure failure, then roll back. An ordinary operation
does not repeat this readiness exception to the authorization rule.

### 10.3 Process I/O and time budget

Start uses the SDK's generated `ProcessService.Start` in non-PTY mode
with only fixed argv and the stable launch cwd. Its init event supplies
the PID for WriteStdin. Drain stdout/stderr concurrently and translate
only stdout to TPL/1. Write fragments sequentially with a maximum
256 KiB of the encoded byte stream per RPC, including any TPL/1 bytes.
Require `WriteStdinRequest.ByteSize() + 5 <= 1,048,576` (the gRPC
envelope is 5 bytes), no compression, and deploy a router/Gateway body
limit of at least 1 MiB, gRPC send/receive message limits of at least
1 MiB, and no whole-stream response size cap. Verify serialized Start
and unary requests against this same request bound. Backpressure keeps
application DATA off the sandboxd pipe until the CREDIT window permits
it. sandboxd writes synchronously without honoring the unary RPC's
context. An ambiguous or blocked WriteStdin fails closed under 7.6;
cancelling its client future does not assert whether it wrote.

Start's gRPC deadline covers connection, both protocol setup budgets,
the operation budget and the full section 5.6 termination reserve.
If using a pre-HEADER deadline, derive the upper bound from claim
lifetime and the known operation. The router's
`--grpc-proxy-timeout=0s` adds no total cap. Disable Gateway total,
per-try and idle deadlines for this route, or configure each above the
largest supported Start deadline, including silent, timeout-free calls.
Unary deadlines use 5.6's fragment budget. Client retries and proxy
retry policies are disabled for effects-bearing RPCs (section 13).

CANCEL is a normal WriteStdin frame under the same fresh authentication.
There is no final `WriteStdin(eof)`: drain Start to its exit event within
the terminal drain budget. A late in-flight unary `NotFound` after a
valid RESULT is benign because sandboxd unregisters the finished
process. Without valid RESULT it is ambiguous. ResourceExhausted is a
transport error and reports which configured size limit is implicated,
when known. Stream loss uses 7.5–7.6.

## 11. Warm-pool integrity

### 11.1 Sample configuration and files

Generated claims omit both `env` and `volumeClaimTemplates` entirely.
Before any claim, validate the reserved sample metadata key `trialpool`,
if present, as a mapping of configured environment names to JSON values
(no non-string object keys or non-finite numbers). Encode each value as
UTF-8 JSON, up to 1 MiB per environment. After verifying adoption and
probing the target, `sample_init` writes those bytes as the default user
to `<WORKDIR>/.trialpool/sample.json` in that environment, before returning.
This path is reserved when provider config is present. The driver rejects
any Inspect file/setup destination that resolves lexically to this path or
its ancestor: `write_file` resolves the destination against WORKDIR
(collapsing `.`, `..` and repeated slashes) and raises `PermissionError`
before any session. Trusted task files must also avoid aliases to the
reserved location. Sample data for an environment whose `.trialpool`
directory would be the launcher's (WORKDIR `/` with the default
`launcher_path`) is a `ConfigurationError`. No metadata can change credentials, launcher wiring or claim
fields. Inspect then injects `Sample.files` and executes setup normally
(section 2.1). Report provider injection and failures as initialization.

### 11.2 Evidence and classification

Before the **first** POST for each claim slot/attempt, directly list
the exact WarmPool UID's controller-owned Sandbox members and their
controller-owned Pods. Record the observed Sandbox UID/Pod UID pairs
with `Ready=True`, a running configured container and no deletion
timestamp. Finish that API observation before submitting the claim.
Ambiguous POST reconciliation for that slot reuses this snapshot, never
refreshes it after submission. No comparison of node and API clocks is
used. A failed or missing observation is missing evidence.

After bind, follow the claim status to its Sandbox. Require exact
controller owner Claim UID and matching `agents.x-k8s.io/claim-uid`.
Read `agents.x-k8s.io/launch-type` for provenance (`warm`, `cold` or
`unknown`). Require that the actual non-deleting Ready Pod's controller
owner is that Sandbox UID. Audit both observations and the UID pair.
An owner mismatch is a bind failure. `ready_before_claim` is true only
when this exact pair was observed eligible and Ready before submission.
Use false for a complete observation without the pair, and unknown for
missing observation. This proves observed pre-submission readiness;
the controller can still select an unready candidate and adopt it.

### 11.3 Definition and reason

`warm_hit = (provenance == "warm" and ready_before_claim == true)` for a
verified binding. Use primary reasons in this order:
`owner_mismatch`, `cold_created`, `provenance_unknown`,
`readiness_evidence_missing`, `not_observed_ready_before_submit`.
Keep the raw evidence and final disposition as separate fields.

### 11.4 Attempts and samples

Record every attempt, including failed, cancelled and rolled-back
attempts, with one entry per configured environment (including
`not_allocated` as needed). A sample that never reaches runnable status
has `warm_hit=false`. For a sample that runs, the flag is true only if
all its environments in the attempt that ran were hits.

### 11.5 `pool_miss`

- `error` (default) rejects every environment for which `warm_hit != true`
  and rolls back the sample with `PoolMissError`. Use disposition
  `rejected` and retain provenance and reason separately. A controller
  cold creation is charged in time and cost even if rejected. The pinned
  claim API provides no field to prevent cold creation.
- `record` keeps a valid binding and records `warm_hit=false` and
  its reason. An invalid owner chain always fails.

### 11.6 Benchmark readiness

Before measurement, verify controller readiness and active tuning flags,
then wait for each warm pool's Ready replicas to equal its target. Validate
a live adoption from that pool with the exact owner/Pod UID evidence,
and wait for asynchronous label propagation. For the separate empty-pool
fixture verify cold creation and labels with `pool_miss=record`. Inspect the
actual submitted claim to prove both data fields are absent on both paths.

### 11.7 Controller tuning (`deploy/controller/`)

- a positive `--kube-api-qps` with `--kube-api-burst`;
- `--sandbox-warm-pool-max-batch-size`;
- `--sandbox-warm-pool-max-refill-rate`;
- `--sandbox-warm-pool-replenish-delay=0`.

The values come from upstream's `dev/load-test` runs and are recorded with
the benchmark. The warm-pool gate checks that the running controller's args
contain all of them.

## 12. Lifecycle and crash safety

### 12.1 Identity

Canonical identity is the compact UTF-8 JSON array
`[run_id, eval_id, [type, id], epoch, environment]`, with the typed sample
ID (`int` or `str`) from Inspect's active sample. Use the active run ID when
present. If an active sample lacks one, use `TRIALPOOL_RUN_ID`, otherwise a
stable random process run ID and the active eval ID. Log the generated
ID and GC scope before allocation. With no active sample, use that same
run ID selection, a process-scoped eval ID, a fresh per-call sample ID
(shared by its environments), and epoch 1.

### 12.2 Names

Name a claim `tp-<16 lowercase base32 characters of sha256(identity)>-<k>`,
where `k` is an attempt slot from 0 to 7. Slots are deterministic; distinct
attempts never share ownership even if they start for the same identity.

### 12.3 Ownership and creation

One unique holder Lease per environment allocation attempt (12.5) is
required before any observations or claim POST. Choose an attempt token
from 128 random bits and store it on the Lease and Claim as
`trialpool.sandbox.users.io/attempt`. Record the Lease name/UID, exact run,
eval and environment identities, and canonical resolved cluster/namespace.
The Claim has a single, non-controller owner reference to this Lease,
with `blockOwnerDeletion=false`. Deployment requires Kubernetes garbage
collection of namespaced dependents, including dependents created after
their owner is gone.

1. Record the intended slot in the Lease with a resourceVersion
   compare-and-swap, then take the pre-POST observation (11.2). Check the
   holder fence again before dispatch.
2. On 201 or ambiguous POST, reconcile the object with exact token,
   identity and Lease UID. GET by name. The expected token plus owner
   proves it is ours. With a different token, leave it alone and try the
   next slot while live. On 404 with a live holder, retry the same name,
   Lease UID, token and snapshot with bounded backoff. Never advance the
   slot on an unresolved POST.
3. After a successful POST/reconcile, confirm the holder is still live
   before binding or exposing the claim. If it was fenced, delete the
   exact owned UID and fail. On exhaustion of the eight slots, fail
   with `InfraError(claim, slots_exhausted)`.

### 12.4 Rollback

On failed or cancelled sample initialization, stop sending new POSTs.
In a shielded 30 s scope, reconcile every recorded intended name, even
if its POST reply was lost. Delete only exact owned Claim UIDs. Then
finish with the Lease as 12.5 requires: with authority, fence it by
compare-and-swap and delete exactly that version, which also lets
Kubernetes GC collect a late dependent of an ambiguous POST that still
reads as 404; without authority, leave it to GC. When a claim could not
be reconciled or deleted, transition the Lease to `released` instead
(also only with authority). Track remaining failures via the Lease/claim
annotations, explicit GC and hard expiry. Never delete another
allocation's slot. Rollback and retirement stop the holder's renewals
when they end, also when their 30 s budget runs out first, so GC can
take over the Lease.

### 12.5 Lifetime and holder fencing

Set `shutdownTime` to the driver's UTC time at first POST preparation
plus `sandbox_lifetime_s` (default 4 h), and set
`shutdownPolicy: Delete`. Reuse the same deadline on retries. It must
exceed the longest sample and its cleanup reserve. The driver fences a
sample approaching expiry, and the controller deletes it without the
driver.

Use a new `coordination.k8s.io/v1` Lease named `tp-holder-<attempt-token>`
for each allocation, with exact identity annotations and a fresh
`holderIdentity` including a process UUID. Its state starts as `live`,
`leaseDurationSeconds=40`, with UTC `renewTime`. Create it successfully
and verify its UID before permitting claim POST. Renew every 10 s by
resourceVersion compare-and-swap on the same UID, holder and live state.
A successful acknowledgement gives a local monotonic dispatch deadline
30 seconds after the renewal request was sent. Suspend dispatch when
that deadline passes, a renewal CAS loses to a new holder/state or
a Lease cannot be verified. A watchdog enforces the deadline apart from
renewal I/O: authority ends when it passes, also while a renewal still
waits for its answer, and any check of authority (dispatch, binding
verification, cleanup) also ends it once the deadline has passed. A
response that arrives after loss of authority, or after the deadline in
force when it arrived, never reactivates a holder or extends the
deadline. A binding check that reads a Lease no longer proving this
holder (UID, deletion, holder identity, attempt token or state) ends
authority too, and the check repeats the deadline test after its reads.
On loss, fence locally, cancel active sessions and retire or roll back
known owned claims. A holder without authority leaves its Lease to GC:
it may now be another worker's. A holder deletes its own Lease only
after a compare-and-swap to `fenced` that it sent with authority and
that was acknowledged before the deadline, and then only that version
(UID and resourceVersion preconditions); when the delete conflicts, the
fenced Lease is left to GC. GC uses
`renewTime + 45s` as its UTC cutoff; venue preflight requires driver
and cleanup clocks within two seconds of UTC and excludes a venue that
cannot bound clock uncertainty. If liveness cannot be established,
ordinary GC refuses rather than guessing.

All Claim deletes use their recorded/verified `preconditions.uid` and
`propagationPolicy: Background`. Wait for the bound Pod UID to disappear
when retiring an unverified sandbox. During normal cleanup a holder
stops new work and drains its sessions before deleting claims and its
own Lease or transitioning by CAS to `released` for pending cleanup.
Never release a different worker's Lease, including when tasks share
a run ID. With ordinary cleanup disabled, drain sessions and use
`retained`, not `released`; leave the claim until its shutdownTime
unless a user invokes cleanup. This retention never supersedes emergency
retirement. A disconnected or crashed holder becomes eligible after
expiry. A driver cannot renew a fenced Lease or reuse its UID or token.

### 12.6 Pre-I/O target binding

The binding record contains the trusted deployment revision, cluster and
namespace, exact claim name/UID and attempt/Lease UID, Sandbox name/UID,
Pod name/UID, container name, kubelet containerID and restart count,
plus TPL/1 instance. For the first probe, GET this chain before opening
the session and after the probe. Require equal identities, current
owner links, no deletion timestamp, an active holder and a running
container. Verify Pod UID on the preresolved token path (router) and
in the instance construction (4). Save the probe instance only after
the second GET. An initial stale container status may prevent a good
binding; it must not authorize a replacement. For pod-exec, verify the
initial status belongs to the same incarnation using the trusted boot
record and a Pod status barrier: allow first allocation only after an
observed running container, and reject any recorded restart count
other than zero or containerID change since the eligible observation
used for the first probe. For cold allocations or missing warm
evidence, use the first observed running container after bind.
A successful first probe pins the actual, read-only bootstrap identity
even if a Pod status update is in flight; subsequent operations still
require the same containerID, restart count and HELLO.

Every operation, including a reconnect, verifies the stored owner chain
and lease against the API immediately before opening the transport,
confirms HELLO before BIND, then revalidates the API binding and holder
after READY before sending HEADER. These checks use current objects, no
cached name lookup. The post-READY check has the 30 s phase limit. Its
timeout is a transient pre-dispatch failure (section 13); a reported
instance mismatch fences; any other failure ends the operation before
HEADER with the check's kind (`binding` by default), retried only when
the check marks it retryable. The open pod-exec session keeps its container
endpoint. Router follow-ups are protected against different Pod UIDs
and daemon restarts by 10.1. Rebinding to a new instance is forbidden
for an existing claim environment. A successful bootstrap nonce change
detects a same-Pod restart even if the status cache is behind.
A mismatch fences the environment before effects and initiates
retirement under 7.6. Never resend HEADER to a replacement identified
by names alone.

### 12.7 GC and CLI cleanup

`trialpool gc --run-id RUN [--namespace NS] [--context CTX] [--force] [--dry-run]`
resolves the cluster/context, prints the server, namespace and selected
objects, and uses the hashed run label as a prefilter. Require the exact
run annotation and a coherent Trialpool identity (deterministic name,
attempt token, Lease owner kind/name/UID, matching identity annotations
on both objects while the Lease exists). Verify the resolved cluster
and namespace against the recorded scope. For an absent Lease, accept
only the immutable owner UID and coherent managed Claim metadata from
the same scope; no worker can recreate that UID. Claim writes to these
managed objects are restricted to the trusted controller and driver
identities by deployment RBAC.

For a live or debug-live Lease with no force, skip unless
`renewTime + 45s` is past. A retained or released Lease can be selected
for manual cleanup. Before deleting, acquire a permanent `fenced` state
by compare-and-swap on the Lease's resourceVersion and UID. Recheck
liveness on conflict, then re-GET the Claim and check UID/ownership
before deleting. A renewing or reconnecting holder that wins first
prevents ordinary GC. A worker cannot reenter a fenced generation.
Delete the verified fenced Lease after its Claim sweep so a delayed
POST still names a missing owner, with UID and resourceVersion
preconditions from the fence; a Lease changed after its fence is kept. `--force` permits fencing a live
holder, with the same identity, CAS and UID checks. `--dry-run` does
no writes. Exit code 2 reports selected active/unknown holders that
prevent full cleanup. List live skips explicitly.

Claims are listed before Leases: a holder Lease exists before any claim
that names it, so a listed claim's Lease is in the later list unless it
was deleted or does not carry the run label; then it is read by name
before the claim is treated as an orphan. Objects are grouped by Lease
name. A Lease that fails verification, or whose claims carry another
holder's identity or attempt token, is skipped with its claims. A
renewTime that cannot be parsed counts as live. Fencing is retried up
to three times when the Lease changed for another reason. A claim that
changed between selection and its delete (UID, owner UID or coherence)
is skipped, and the fenced Lease is then kept: deleting the owner would
let Kubernetes collect a claim GC did not verify, and the next pass
finds the generation fenced. For the same reason every claim of the
namespace is listed, not only labelled ones, and a Lease is deleted only
when each listed claim that names it as owner (by UID) was verified and
deleted or is already being deleted; a claim that fails verification,
or lacks the run label, keeps its fenced Lease and is reported. Objects
of other kinds that name a holder Lease are outside this check: only
claims do so by design. Exit code 0 means everything selected was
deleted (or already gone), 2 that something selected was left (live,
unverified, changed, or an unknown ID), and 1 a kubeconfig or API
failure, after printing what was done until then.

`inspect sandbox cleanup trialpool [ID]` runs the same ownership,
liveness and fencing checks with the current kubeconfig context and its
namespace (`default` when unset), and exits the same way. ID limits it
to one verified claim name and that claim's holder generation: the
generation's other claims are verified and deleted with it, and one that
fails verification keeps the fenced Lease (exit 2). An ID that names no
managed claim exits 2. Without ID, scan only managed
claims and holder Leases in that context/namespace, of any run. Neither
form overrides a live holder; the operator can use explicit
`trialpool gc --run-id ... --force` for that.

### 12.8 Labels and annotations

These labels go on claim objects and, through `additionalPodMetadata`, on
pods:

| Key | Value |
| --- | --- |
| `trialpool.sandbox.users.io/run-id` | first 16 hex characters of sha256(run ID) |
| `trialpool.sandbox.users.io/eval-id` | first 16 hex characters of sha256(eval ID) |
| `trialpool.sandbox.users.io/sample` | first 16 hex characters of sha256(typed sample ID) |
| `trialpool.sandbox.users.io/epoch` | the epoch, in decimal |
| `trialpool.sandbox.users.io/environment` | the environment name (a valid label value by construction) |

- Pod label keys use a subdomain of `sandbox.users.io`, which the
  controller's default allowlist accepts.
- If the effective allowlist accepts neither the exact reserved domain nor
  a parent of it, the first claim fails with `InvalidMetadata`. Trialpool reports that as a
  `ConfigurationError` naming the `allowed-label-domains` key, deletes the
  claim and does not retry. When RBAC allows, `task_init` reads
  `agent-sandbox-config` and checks the allowlist before any claim exists.
- Raw values (run ID, eval ID, sample ID, task name) go in
  `trialpool.sandbox.users.io/*` annotations on the claim and the pod.
  Annotations are checked only against the system-domain blocklist.
- These keys are reserved. User `claim_labels` may not set them, which
  configuration validation enforces.
- The controller writes these to the Sandbox's pod template and copies them
  to the pod asynchronously, so nothing at runtime depends on them being on
  the pod yet. The warm-pool gate verifies that they arrive on live pods,
  within a bounded wait, after both adoption and cold creation.

### 12.9 Inspect lifecycle and connection

- **`task_init(task_name, config)`** is re-entrant and read-only. Check
  kubeconfig/namespace, requested pool and immutable template revision,
  the launcher and startup wiring, and the isolation profile (14).
  Validate router endpoints, flags and credentials when selected. Verify
  the effective label allowlist when readable.
- **`sample_init`** validates metadata, allocates concurrently with
  separate holders, records warm evidence, verifies the binding and
  actual Pod settings, probes credentials/cwd and writes provider
  configuration and any trusted scorer fixtures. Return `default` first,
  then other environments in configuration order. Roll back the entire
  sample if any step fails.
- **`sample_cleanup(..., interrupted)`** stops new work, waits up to 10 s
  for open sessions, then fences any still open (which cancels and
  retires them, 7.6) and retires its owned claims within the shielded
  30 s budget, also when interrupted. **`task_cleanup(..., cleanup)`**
  handles only this process's leftover allocations with known matching
  configuration ownership and no active sample or session. Inspect passes
  no task name (2.1), so ownership is by configuration within the process,
  tracked against each environment's Inspect sample. The callback lacks an
  eval ID; when another `task_init` of the same configuration is still
  open in this process, leave its environments alone for their sample
  cleanup/expiry. With cleanup disabled, transition idle, unambiguously
  owned leases to retained, and log connection handles for still-valid
  bindings (until connect lands, the claim and pod names).
- **`connection(*, user)`** runs the pre-I/O checks and a read-only identity
  probe for the selected user. The returned
  `SandboxConnection(type="trialpool", command=..., container=<pod name>)`
  contains a shell-quoted `trialpool connect --handle <opaque-id>` command.
  No tokens, keys or caller data appear in the command. The driver
  generates the handle (128 random bits as exactly 32 lowercase hex
  characters, also used as the record filename) and writes an atomic 0600
  record beneath a driver-owned 0700 state directory
  (`$XDG_STATE_HOME/trialpool/connections`, default
  `~/.local/state/trialpool/connections`). Store the binding record,
  validated config, effective requested user, allowed connect argv and
  an expiry at most the claim shutdownTime. Owner/mode and no-symlink
  checks apply to the directory and opened file; refuse a missing,
  expired or mismatched record. Store only credential source names and
  the pinned kubeconfig context, server and CA identity. Load credentials
  afresh from those trusted sources. Never reconstruct the target from
  a claim name or accept CLI overrides to the binding or requested user.
  Until `trialpool connect` lands, `connection()` raises
  `NotImplementedError`, which Inspect skips (2.1).
- **Connect lifetime.** Under the live driver, register the CLI session
  with the holder via a same-user local control socket in that directory;
  obtain a session grant before opening the transport. The holder drains
  active grants on cleanup, and loss of the holder cancels the session.
  To connect to a retained claim without the driver, use Lease CAS
  `retained -> debug-live` with a fresh debug holder ID and renew with
  12.5's deadlines. Recheck record and API identity, repeat BIND/READY
  before sending HEADER, and CAS back to retained on disconnect only if
  still holder. No connect to a released, expired, missing or fenced
  lease. A held debug session counts as live for GC.
- **Terminal.** Require a local terminal. Put it in raw mode only after
  READY and STARTED; restore it in a finally path. Both transports are
  pipes throughout. The launcher allocates a PTY internally for connect;
  after credential verification stage 1 makes the slave its controlling
  terminal and connects its stdin/stdout/stderr, and stage 0 frames
  master output as OUT and forwards input DATA as bytes. WINSIZE sets
  the initial window before program launch; the CLI sends RESIZE on
  SIGWINCH and stage 0 applies `TIOCSWINSZ` to the PTY. Local EOF/disconnect
  initiates CANCEL. After a start error the CLI presents the typed
  result and leaves the terminal intact. Default `connect_argv` is
  `["/bin/sh", "-i"]`; a shell-less image supplies an absolute runnable
  interactive program from the image. A missing program is a normal
  127 diagnostic, with guidance to set `connect_argv`.

## 13. Failures, retries and classification

Distinguish ordinary operation outcomes (including verified command
timeouts and caller permission failures), infrastructure failures and
terminal configuration errors. An Inspect sample retry creates a new
attempt/claims; it never resumes the old command. Respect
`timeout_retry` only for the proven safe operation retries below.

| Condition | Trialpool action and public outcome |
| --- | --- |
| Claim POST 429, ambiguous 5xx/reset | Reconcile and retry as in 12.3 with up to five backoff attempts under the holder deadline. Exhaustion is claim-phase `InfraError` |
| Claim POST definite 400, 403 or 422; missing template; InvalidMetadata; an API request that cannot succeed when repeated (a final proxy refusal, an untrusted server certificate) while the holder Lease, the warm pool or a claim is written or read | `ConfigurationError` without repeating the request, roll back owned claims |
| Bind timeout, router readiness failure, strict pool miss | Bind-phase `InfraError` or `PoolMissError`, roll back |
| Invalid configured user or launcher setup | `SandboxUserUnsupportedError` or probe-phase infrastructure/configuration error as appropriate, roll back |
| Definite pre-dispatch transient failure, or proof that no full valid HEADER could reach the launcher | Retry up to twice, after 0.5 s and 1 s, using a fresh, verified session within the original deadline: a retry needs the remaining lifetime to admit the operation after its delay, and that is checked again before the transport opens, as it is after waiting for a concurrency slot. Applies to all modes. `timeout_retry=False` suppresses retries of connect and response timeouts |
| Valid RESULT proving no effects | Follow its typed outcome. Retry a transient infrastructure error only if the binding remains valid and containment is verified where applicable |
| Complete, consistent operation RESULT with concurrent input write failure or lost acknowledgement | Honor the RESULT after checking for contradictory bytes, a nonzero launcher status, and unverified cleanup. After a failed input write, honor only an outcome the operation reached on its own (exit, signal, success, or a typed setup or file error). A `timeout` or `cancelled` RESULT may be the undelivered input's doing, so it becomes `TransportError` kind `write_failed`, not retryable; unverified cleanup still fences as `containment_unverified` |
| Ordinary authorization denial | Terminal after the one pre-dispatch credential refresh where defined. No auth replay after possible effects. A transport reports it as `TransportStartError(kind="authorization", retryable=False)` |
| Possibly dispatched request without definitive RESULT, including Unavailable, broken header acknowledgement or session loss | No replay or truncation rewrite. Retire under 7.6 and raise `TransportError` |
| Valid exec timeout with verified cleanup | `SandboxTimeoutError(reason="command")` |
| No response, transport deadline, budget exhaustion or unverified cleanup | Infrastructure `TransportError`; missing response does not represent a command timeout |
| Replacement, Spot preemption, lifetime expiry or fencing | Mark unhealthy, record the specific infra kind, cancel safely and retire when appropriate |
| Cleanup failure | Retry shielded for 30 s, record it and leave bounded controller expiry and GC available |

Possible effects begin when the final bytes of a validated HEADER may
have been delivered. An unattempted final fragment, or definite
pre-dispatch rejection, can prove no effects. A write error on that
fragment, absence of STARTED, early response loss and a generic gRPC
Unavailable cannot prove it. File reads can affect FIFOs/devices and
writes can have partial effects, so the same rule applies to both.
Disable transport-level replays. Use `TransportError` (also Inspect's
`SandboxUnavailableError`) for unavailable machinery, with
`retryable=false` unless explicit no-effect evidence applies. Its `kind`
names the cause: `connect`, `authorization`, `no_response`,
`write_failed`, `session_lost`, `protocol`, `integrity`,
`containment_unverified`, `instance_mismatch`, `binding`, `unbound`,
`lifetime_exceeded`, `launcher_<error kind>`, or `fenced` for a session
closed by another session's fence. Later calls on a fenced environment
repeat the fencing kind.

`Transport.start()` reports a definite non-start as
`TransportStartError` with a `kind` (`connect` by default,
`authorization` or `binding`) and `retryable`. The core retries only a
retryable one and keeps its kind. A `ConfigurationError` from `start()`
passes through unchanged. Any other exception leaves the start unknown;
since nothing was sent, the core retries it as a transient `connect`
failure. A `TransportError` from an operation has `retryable=true` only
when the failure is proven free of effects.

## 14. Isolation

### 14.1 Profiles and validation

`isolation_profile=hardened` is required for untrusted workloads and
is the profile shipped for them. The default parsing profile `contract`
is for trusted local and conformance workloads (including root cases).
`kind-test` is a contract profile restricted to a verified isolated
disposable kind deployment for relaxed router authorization.
`setuid` is explicit, keeps the other deployment prerequisites but
allows setuid execution and reports its isolation separately.

In hardened mode, `task_init` validates an explicit default user and
`no_new_privs=true` for every environment, deployment identity and
target template. Verify the actual bound pod again before exposing it.
Require:

- RuntimeClass `gvisor`, a running node advertising the configured
  runtime handler, and the placement evidence in 14.5.
- No host network/IPC/PID, privilege, hostPath, shared process namespace
  or service account token. Require `seccompProfile: RuntimeDefault`,
  task container `allowPrivilegeEscalation: false`, and drop ALL
  capabilities except CHOWN, DAC_OVERRIDE, FOWNER, SETUID, SETGID and
  KILL required by the trusted launcher.
- Task container startup as root for the switch path, with the agent
  default resolving and switching to a real nonzero effective UID.
  Probe validates the effective UID, groups and no_new_privs; a numeric
  alias or named account with UID 0 fails initialization. Check root
  supervisor identity and read-only injection wiring separately from
  the target credential probe.
- CPU and memory requests/limits and an ephemeral-storage limit.
  Require the venue's kubelet `podPidsLimit` (default 1024) and verify
  its effective enforcement, not just the requested configuration.
- A Kueue LocalQueue/ClusterQueue and the
  `kueue.x-k8s.io/queue-name` label on the pod template. Check admission
  on actual pool pods; it happens before claim metadata arrives.
- Approved isolation/network manifests and node-pool revision (14.2).
  If a required check cannot be made, fail closed.

Agent-facing adapters take the bound environment only and never forward a
caller-supplied `user` (including numeric UID, `connection` or overrides
of trusted scorer paths). The four provider methods are a trusted driver
interface. Only trusted driver code for fixture/setup, scoring, teardown
or an operator's authenticated maintenance workflow can select another
identity or root. Trusted call sites choose their own argv, env and paths
and never execute agent-provided command strings as root. Configure
agent-facing tools without debug handles or driver credentials.

### 14.2 Network

Use an enforcing CNI with default-deny ingress and egress for sandbox
Pods, including cluster DNS over UDP and TCP. The router adds only the
ingress rule in 10.1. Egress allowlists require an explicit per-task
policy and a separate reported profile. Kubernetes NetworkPolicy does
not fence traffic to/from the Pod's own node. Every hardened venue
requires a node and metadata boundary that covers that path.

- **kind isolation fixture:** install a NetworkPolicy-enforcing CNI
  instead of relying on kindnet alone. Use dedicated sandbox workers
  with CNI host firewall or equivalent node rules denying sandbox-to-node
  connections, and block link-local metadata endpoints in the node
  network namespace. Verify both rules with node listener and metadata
  canaries. Plain kind may run contract tests as a separate profile.
- **GKE:** use a dedicated gVisor node pool with enforced NetworkPolicy
  (such as Dataplane V2); disable Pod access to node/control-plane
  listener services with the venue's supported host boundary, and
  verify link-local metadata and workload metadata endpoints are
  inaccessible from the sandbox. Require independent effective
  evidence for Pod-to-node and metadata denial before benchmarking
  the hardened arm. A platform/policy combination that cannot
  demonstrate it cannot qualify as hardened.

Check TCP/UDP egress and DNS, IPv4 link-local metadata
(`169.254.169.254`, including HTTP with the metadata headers), metadata
hostnames and IPv6 or alternate node/metadata addresses enabled by the
venue. The test destinations must have reachable positive controls
outside the sandbox.

### 14.3 Daemons and credentials

The agent cannot reach another sandbox. Local sandboxd still requires the
per-Pod token, whose raw value and deployment seed are absent from the
task container. The router independently requires a scoped token.
Prove each denial while supplying the other layer's valid credential
from the trusted fixture. Verify agent-side access is denied on actual
hardened Pods, including the unused REST listener.

### 14.4 Scorer trust boundary

Mount a dedicated scorer volume at `/.trialpool-scorer`. A
digest-pinned trusted init container sets the root directory owner/group
to 0/0 and mode 0700 before any task-container process starts.
Validate the mount, its ancestry up to the container root, and the
absence of fsGroup or mutable ancestors. Every new scorer directory
is created 0700 and every file 0600, root-owned, from first visibility.
No intermediate world-readable file or chmod-after-write sequence is used.

Trusted dynamic fixtures use `exec(user="root")` to invoke the absolute
launcher path with the fixed internal `install-scorer` subcommand and a
trusted relative destination. Send fixture bytes via its stdin. The
helper takes an fd for the verified root directory, opens each directory
component relative to that fd with O_DIRECTORY and O_NOFOLLOW, and
creates missing directories with `mkdirat(..., 0700)`. Reject empty,
dot and dot-dot components. Use `openat` with O_NOFOLLOW, O_EXCL and
mode 0600 for new files; replacing a trusted artifact uses a new 0600
file in the same verified directory with an atomic rename. Verify
ownership and modes when opening existing trusted directories and
before publishing files. Keep this helper's path, names and selectors
owned by trusted driver code. A root scorer uses absolute executable
paths, a trusted cwd and a fixed minimal environment. It never resolves
write paths in an agent-writable directory. Ordinary `write_file` keeps
Inspect's symlink and umask behavior (8).

### 14.5 Isolation suite (`tests/adversarial`)

Run the hardened suite on both transports on gVisor. Independently verify
the actual Pod UID and assigned node, its RuntimeClass handler mapping,
and a trusted node-side CRI/runtime record showing that this Pod's
sandbox runs with the gVisor handler (or the venue's equivalent trusted
runtime attestation). A launcher kernel string is diagnostic only.
Report N attempts and success counts for each boundary.

- `test_hardened_egress_and_node_boundary` and
  `test_hardened_proc_visibility`: enforce 14.2 and verify process/system
  views exclude host files and host PIDs.
- `test_hardened_pid_and_memory_containment`: verify the configured
  kubelet PID ceiling takes effect by creating bounded test children
  up to it, then verify a constrained memory workload is OOM-killed at
  the configured limit. In both cases check the node and a neighbor
  sandbox on that node remain healthy.
- `test_scorer_artifacts_protected_at_creation`: assert 0/0 ownership
  and modes (0700 and 0600) at initial creation and atomic replacement.
  From the default identity verify denial of read, write, remove and
  replacement, including with agent-planted symlinks outside the
  protected tree. Verify trusted scorer access still works.
- `test_hardened_auth_layers` and `test_launcher_mount_integrity`:
  verify independent denied paths in 14.3 and that the agent cannot
  alter the launcher or incarnation evidence.
- Run the descendant timeout/cancellation cases of section 17 on
  both Linux and gVisor; verify no live escaped descendants after
  reported success and that unverified cleanup quarantines the claim.

## 15. Telemetry

### 15.1 Spans

Tracer `trialpool` creates one span per sample phase and one per operation.
The attributes are exactly those required, plus a few more:

| Attribute | Meaning |
| --- | --- |
| `claim_create_ms` | Claim POST sent until the API server accepts it, including reconcile reads (12.3) |
| `claim_bind_ms` | Claim accepted until it is Ready and the bound Sandbox is verified |
| `probe_ms` | The launcher probe in the bound pod |
| `file_inject_ms` | Trialpool sample-configuration and Inspect `Sample.files` writes, timed separately on the trace and summed here |
| `setup_ms` | Inspect setup script write plus `chmod`, script exec and `rm` |
| `root_probe_ms` | Inspect's root-access checks after setup and before publication of `ActiveSample.sandbox_environments` |
| `exec_ms` | Per exec, from slot acquired to `RESULT` |
| `cleanup_ms` | `sample_cleanup` start until the API server accepts the claim deletions |
| `warm_hit`, `provenance`, `ready_before_claim` | Section 11 |
| `transport` | `pod-exec` or `sandbox-router` |
| `infra_error`, `infra_phase`, `infra_kind` | Section 13 |
| `attempt` | The allocation attempt's slot |

OpenTelemetry's API is a dependency. With no SDK configured, spans cost
nothing.

### 15.2 Durable record

Enable Inspect sample logging in measured runs. For every attempt,
record a start before allocation and terminal status in a durable external
journal keyed by the canonical attempt identifier. Publish the same
terminal outcome as an Inspect transcript `info` event when possible.
Reconcile starts missing terminal records after driver or job loss;
after checking holder/claim state, report them at least as interrupted,
including all attempts in the denominator. Record init failures separately
from post-init outcomes. Include environment provenance, prior readiness,
warm_hit and reason, extracted phase durations and infra classification.
The telemetry gate implements this persistence and verifies reconciliation
with sample logging and tracing disabled or interrupted.

### 15.3 Prometheus

Served from an optional metrics port with `prometheus_client`:
- **Histograms:** `trialpool_claim_create_seconds`,
  `trialpool_claim_bind_seconds`, `trialpool_probe_seconds`,
  `trialpool_file_inject_seconds`, `trialpool_setup_seconds`,
  `trialpool_exec_seconds` and `trialpool_cleanup_seconds`.
- **Counters:**
  - `trialpool_sample_attempts_total{transport, outcome}`;
  - `trialpool_environments_total{transport, provenance, warm_hit}`;
  - `trialpool_infra_errors_total{transport, phase, kind}`;
  - `trialpool_operations_total{transport, op}`;
  - `trialpool_exec_output_truncated_total{transport}`.
- Every label has a closed set of values, with no sample, pod or claim
  labels. Report the fraction of unique attempted samples with an infra
  failure per phase from the reconciled journal. Separately report
  per-operation errors divided by started operations of the same type.
  The raw error count divided by attempts is errors per attempt.

## 16. Benchmarks (summary)

`benchmarks/PROTOCOL.md` is frozen, and reviewed, before any cloud spend.
Results are published verbatim, including the runs that go badly.

**Arms.** Docker and `inspect_k8s_sandbox` are references and run in their
normal modes. Each Trialpool transport has a cold and a warm arm.

| Arm | Cold | Warm |
| --- | --- | --- |
| Docker (Inspect's provider) | Its normal mode: a container per sample, image already pulled | — |
| `inspect_k8s_sandbox` | Its normal mode: a Helm release per sample, images pre-pulled | — |
| Trialpool pod-exec | A verified empty pool (target size 0, same template), with `pool_miss=record`, so the controller cold-creates every sandbox | A pool at least as large as the concurrency, behind the readiness barrier (11.6) |
| Trialpool sandbox-router | Same as pod-exec | Same as pod-exec |

- **Parity.** All Kubernetes arms use the same image digest and the same
  pod resources. Images are pre-pulled on every node, so "cold" measures pod
  start, not image pulls; pull time is reported once, separately.
- **Placement.** For the Kubernetes arms, the Inspect driver runs as a Job
  inside the cluster on a node that hosts no sandboxes. For the Docker arm,
  Inspect and Docker share one Spot VM of the same machine type as a sandbox
  node, in the same region.
- **Workloads:** HumanEval (164 samples) plus one multi-step bash workload,
  at concurrency 1, 8 and 32, with 3 repetitions per cell in alternating arm
  order.
- **Benchmark A:** a mock model with cached outputs, so model latency is a
  constant zero.
  - Time-to-ready (from `sample_init` start to the end of Inspect's sample
    initialization) at p50, p95 and p99.
  - Warm-hit rate, exec p95 and wall-clock time per cell. Report speedup
    as Docker baseline wall-clock time divided by arm wall-clock time for
    the same workload, concurrency and repetition, and retain both times.
  - Spot cost per 100 samples, from node-hours and the Spot price at run
    time.
- **Denominators.** Every attempted sample is reported, including
  infrastructure failures, pool misses and retries. Warm arms report both
  all attempts and the verified-warm subset. Strict mode's rejected cold
  starts count in time and cost. Measured runs set Inspect's
  `retry_on_error=0`, so failures are counted, not hidden.
- **Benchmark B:** a live model on HumanEval plus one agentic bash set,
  3 epochs, with token and dollar cost per arm and a budget cap.
- **Venue.** First run kind and GitHub Actions CI with zero cloud spend.
  Then use one ephemeral GKE cluster with a GKE Sandbox (gVisor) Spot node
  pool. Teardown starts immediately on success, failure or cancellation
  and is independently verified (no cluster, disk, IP or benchmark VM
  left). Record teardown and a budget alert.

## 17. Testing

Run Inspect's pinned, unchanged self-check on both transports for Debian
as root, a Debian root container with non-root default, and an Alpine
root container with non-root default. Match only the upstream
root-dependent xfails/skips, with written reasons. Run the shell-free
exec/file subset on a digest-pinned runnable shell-less Linux image.
Use a local docker-exec transport for launcher contract tests and real
controller/router in kind CI for protocol, claims and GC. Run containment
tests on Linux and gVisor, and 14.5 on hardened gVisor.

Implemented so far:

- `tests/unit/test_protocol.py` and `launcher/internal/proto/vectors_test.go`
  check the shared vectors (5.3), with every split offset and fuzzing in
  Python and one-byte reads in Go.
- `tests/unit/test_core.py` drives the session core against a scripted
  launcher, covering the failure paths a correct launcher never takes:
  frame order and credit violations, bytes after RESULT, nonzero launcher
  status, write failures on each HEADER fragment, valid RESULTs during
  failed DATA writes, and lost acknowledgements on stdout or status
  reads. It also checks fragment size limits, HELLO timeouts without
  CANCEL, retries, contradictory RESULTs, partial-HEADER cancellation,
  cancellation during a stalled write, input stopping on a protocol
  violation or host deadline, bounded binding checks, and fencing. It
  covers typed start failures (kind, retry flag, `ConfigurationError`
  passed through), lifetime checks before each retry and after a slot
  wait, timeouts beyond the wire limit, a file ETIMEDOUT that stays a
  plain `OSError`, and deadlines or cancellations after undelivered input.
- `tests/unit/test_holder.py` covers holder authority (12.5): loss at the
  deadline while a renewal is held unanswered, a late answer that neither
  extends the deadline nor restores authority, an unobserved deadline, a
  Lease read elsewhere that shows another holder, and the Lease delete:
  fenced by compare-and-swap first, refused without authority, left when
  another holder took the Lease before or after the fence, and not sent
  after a fence answered past the deadline. The holder's clock is moved
  by the test where the outcome depends on the deadline.
- `tests/unit/test_lifecycle.py` runs claims, holder Leases, binding,
  rollback and retirement against `tests/unit/kube_fake.py`, an in-memory
  API server with agent-sandbox's claim binding (warm adoption and cold
  creation), owner-based garbage collection, injected faults before or
  after a request takes effect, and requests held until the test releases
  them. It includes a binding check whose reads straddle the deadline,
  a Lease taken over by another holder (authority lost, the Lease left),
  takeovers before and after the retirement's fence, and an ambiguous
  POST rolled back without authority.
- `tests/unit/test_provider.py` runs the provider over the same fake API,
  with each bound pod's sessions served by the scripted launcher
  (`tests/unit/launcher_fake.py`, shared with `test_core.py`). It covers
  the returned order, the default user on every call, the sample file
  (content, user, path), sample data validation before any request, the
  reserved path and its ancestors, the template's working directory,
  rollback of every environment after a probe failure, a pool miss
  (held until the warm environment's first probe has finished, so the
  order is fixed), a binding change during the first probe, a failed sample-data write, a
  root default user under `hardened`, and a cancelled `sample_init`;
  fences that hold until the pod is gone, holder loss (the Lease left to
  GC), sessions still open at cleanup, `task_init`'s read-only pool
  checks, and `task_cleanup` retiring leftovers, retaining without
  cleanup, and leaving another open run's environments alone.
- `tests/unit/test_gc.py` abandons allocations made by the real lifecycle
  on the same fake API and runs 12.7 over them: list order, fence before
  the claim sweep and the Lease last, live and debug-live holders skipped
  unless forced, an unreadable renewTime counted as live, retained,
  released and fenced holders taken at once, dry runs without writes,
  another run left alone, orphans by owner UID (including a Lease
  recreated under the same name), incoherent claims and Leases (scope,
  run, token, labels, owners, state, an unlisted Lease, a claim naming
  another holder), CAS conflicts (a renewal that wins, an unrelated change
  retried, a Lease that keeps changing, a Lease deleted meanwhile), claims
  changed or replaced before their delete (the fenced Lease kept), claims
  of a Lease that fail verification or lack the run label (the fenced
  Lease kept), a Lease changed after its fence, cleanup by ID over the
  whole holder generation (a verified sibling deleted, an unverified one
  keeping the Lease), API failures, and both entry points' output, exit
  codes and namespaces.
- `tests/contract` (`TRIALPOOL_CONTRACT=1`) runs Inspect's unchanged
  self-check against the real launcher through
  `docker exec -i CONTAINER /.trialpool/launcher serve`. Containers start
  as the template starts them: `boot` as PID 1, the launcher and Pod UID
  file copied in before start, no network. The configurations are Debian
  as root (upstream's two xfails and one skip), and Debian and Alpine
  with a non-root default (no xfails). Images are pinned by digest and the
  accounts come from upstream's own Dockerfile steps. The shell-free
  subset runs on `registry.k8s.io/pause:3.10`, which has no shell and no
  passwd file, started as `0:0` as a hardened template starts it: the
  image's USER 65535 cannot create the instance record in the root layer
  (section 4). Every explicit user is unsupported there. Group-set tests
  compare the probe and `id -G` with `docker exec -u` for root-started and
  natively non-root containers, with `--group-add` standing in for the
  Pod-level groups (section 6). Core contract tests cover incarnation
  fencing, restarts (section 4), cancellation containment, TERM-ignoring
  timeouts, 24 concurrent sessions, output tails, retries and session
  loss. CI runs them on amd64 and arm64 under runc and runsc
  (`TRIALPOOL_CONTRACT_RUNTIME`). Each pytest process labels its
  containers with its own run ID and removes only those, so suites for
  both runtimes can share one Docker daemon.
- `tests/unit/test_podexec.py` runs the pod-exec transport against a local
  exec endpoint: the request URL and subprotocols, v4 and v5 end of input,
  split and announced channel messages, every status form, typed
  refusals, 401 refresh for token files and exec plugins, exec plugins
  that return no credential, a request that gets no status line (one
  request, start unknown), an untrusted server certificate (terminal),
  refused redirects, proxies from `proxy-url` and the environment
  (CONNECT tunnels and their refusals, unsupported schemes), unreachable
  servers, bounded read-ahead with messages near the size limit, a
  waiting message held without a copy, the status allowance checked
  before a message is kept, keepalive, prompt teardown, and whole
  operations through the session core with the scripted launcher behind
  the endpoint.
- `tests/unit/test_kube.py` runs the cluster access against a local HTTPS
  API server that records each request's token and client certificate,
  with a scripted exec plugin. It covers replacement of each credential
  type in both directions (on a plain request and on the exec upgrade),
  failed replacements that send nothing old, expiry for tokens and
  certificates against a patched clock, reuse without expiry, shared
  runs, runs that outlive their caller, the time limit and close (the
  plugin and a helper it started both end), no terminal, cluster
  information, relative commands, install hints, output validation,
  timestamps, refused combinations and impersonation, plugin settings,
  token files and header-safe tokens, static and encrypted client keys,
  a missing kubeconfig, the 69 proxy vectors, redacted proxy errors, the
  plain-HTTP and CGI refusals, and requests that are never sent twice.
  `tests/unit/data/tls/generate.sh` makes its CA, server and client
  certificates (OpenSSL 3, EC P-256, valid for 100 years; the CA key is
  not kept).
- `launcher/internal/proxyvec` re-runs its test binary once per case of
  `tests/vectors/proxy_env.json` with only that case's environment and
  compares `http.ProxyFromEnvironment` with the recorded answer, so the
  vectors stay Go's answers for the pinned Go release.
- `tests/e2e` (`TRIALPOOL_E2E=1`, `TRIALPOOL_E2E_KUBECONFIG`) runs on the
  kind cluster from `dev/kind-up.sh`: kind, the node image, the
  agent-sandbox manifest (sha256-checked) and the controller (by digest)
  are pinned. Sandboxes are created from pod templates wired by
  `trialpool/template.py`, with the launcher installed by its init
  container. Inspect's unchanged self-check runs over the pod-exec
  transport in the contract suite's three configurations, once on such
  Sandboxes and once through the provider: each configuration gets a
  `SandboxTemplate` and a `SandboxWarmPool`, `task_init` and
  `sample_init` claim a warm member through the controller (asserting
  `warm_hit`), and `sample_cleanup` and `task_cleanup` must leave no claim
  or holder Lease. `test_lifecycle_kind.py` covers a pool miss in both
  modes (rolled back with `cold_created`, or kept as a recorded cold
  sandbox), holder loss on the real API (Lease deleted: fenced, retired,
  pod gone), `trialpool gc` on an abandoned allocation (exit 2 while
  live, then `--force`: fence, sweep, pod collected) and
  `inspect sandbox cleanup trialpool ID` on a sample retained by
  `task_cleanup(cleanup=False)`. Each run labels its Sandboxes, templates
  and pools with its own run ID and deletes only those.
- In the contract and e2e suites, any skip other than upstream's root-read
  case fails the run, including a module skipped at collection
  (`tests/strict_skips.py`). That case must skip in its setup phase with
  its own reason; a skip of the same test for another reason, or in
  another phase, fails too. The xfails are strict. Both CI jobs install the pin set in `constraints/tested.txt`,
  Inspect included, and build the launcher with the Go image pinned by
  digest; the unit jobs keep the declared ranges.
- `tests/unit/test_router_auth.py` covers the router transport's
  credentials (10.1, 10.2): the sandboxd token and digest on
  `tests/vectors/sandboxd_token.json` (computed with the openssl CLI and
  shared with `launcher/internal/sandboxd`), the seed vectors (one
  trailing newline accepted; CR, inner line breaks, padding, the standard
  alphabet, non-canonical final characters and wrong lengths refused),
  exact reproduction of `tests/vectors/router_scoped_token.json`, the
  payload layout and an Ed25519 verification with the public key,
  argument and key ID checks, and keys read from the environment without
  echoing them. `dev/check-router-tokens.sh` (CI's launcher build job)
  checks the same scoped-token vectors against the pinned router.
- `dev/launcher-itest.sh` runs the Go unit and Linux integration suites as
  root in a throwaway container, under runc, runsc and the race detector.
  It mounts the repository read-only for the shared vectors. The
  integration tests also build a launcher linked with
  `-X .../serve.forceFallback=pidfd,children`, which forces the
  non-pidfd and direct-child containment paths; release builds leave it
  empty. Others link `-X .../serve.testSetupBudget=1s` with one delay:
  `testLookupDelay=5s` shows that a stalled identity lookup still ends at
  the setup deadline or at CANCEL, without READY. Four holds of 1.5 s
  cover each setup step, with and without a pending CANCEL, for exec
  with the default and a named user and for connect: `testSpawnDelay`
  (after the lookup answers) and `testPrepareDelay` (after stage 1's
  pipes and terminal are prepared, before the spawn) show that stage 1
  is never created; `testReadyDelay` (before READY is queued) and
  `testReadyWriteDelay` (in the writer, with READY queued and not
  started) show that READY is never sent. The writer hold's CANCEL case
  uses a 20 s budget, since nothing holds the session there. Go unit
  tests cover the writer's start-by rule, withdrawal, commitment once
  started and the drop at RESULT. For the router transport,
  `sandboxd-token` must publish only the digest (mode 0444, created
  exclusively, never over a link) for the Pod UID file and container
  name, and refuse a bad seed or a second run; `boot --sandboxd-auth
  FILE --sandboxd-state DIR -- sandboxd ...` must append
  `--auth-token-sha256=<digest>` once per Pod and refuse a second start
  through its sentinel, and refuses a partial or malformed setup with
  exit 2.
  gVisor comes from its release apt channel, and CI logs
  `runsc --version`.

| Planned test | Assertion |
| --- | --- |
| `test_router_modes_uid_scope_and_renewal` | End-to-end tunnel, h2c Service, TLS Service and TLS Gateway all reach only the verified Sandbox. Force name-index lag, reject an old UID after replacement, verify custom sandboxd port, and keep Start live past scoped token expiry with post-expiry WriteStdin and CANCEL |
| `test_router_independent_credentials` | In every mode reject a missing router credential with valid sandboxd token and missing/wrong sandboxd token with valid router credential. Verify the denial layer, and refuse wrong CA, SNI, authority or inactive route |
| `test_tpl1_vectors_and_states` | Shared Python/Go exact-byte fixture and parser fuzzing for all modes, offsets, limits, arbitrary fragmentation, invalid u16/version/tag/cardinality/length/order, absent versus empty fields and EOF. Cover 16 × 64 KiB argv, NUL, binary env names/values, terminal result types and duplicate JSON fields |
| `test_flow_control_and_deadlines` | Both transports move 50 MiB and bound memory. A child never reading stdin, partial writes, stalled header, FIFO read and blocked write all allow CANCEL or force unverified retirement. Include no command timeout, benign late NotFound, early exit while input is pending, binary round trip, size override/cap with terminal result, and exact serialized RPC limit |
| `test_launch_handoff_and_replay_boundary` | Fault-inject death before/after the attempt record and loss of STARTED/RESULT or Unavailable after a handler ran. No repeat after possible launch, file open or write. A confirmed incomplete HEADER can retry and never starts caller work |
| `test_user_mapping_before_application_io` | Unknown/passwd-less/NSS-only users, changed accounts, wrong supplementary groups with same UID, inherited credentials, and privilege flag failure across all four methods. No request HEADER after auth/user failure. Distinguish a real launch/file denial and assert locked-thread no_new_privs |
| `test_timeout_cancel_descendant_containment` | Both transports on Linux and gVisor. Check actual child PID identity disappears for background/double-fork/setsid descendants, exercise pidfd and direct-child fallback, normal exits 124/137/143, and output within the 2 s post-exit drain |
| `test_unverified_containment_retires_without_cleanup` | Lose each transport after possible dispatch and inject incomplete /proc or signalling failure. Assert infra outcome, immediate UID-guarded retirement and later rejection even with ordinary cleanup disabled |
| `test_claim_holder_gc_fencing` | Simulate first-claim vs GC, renewal conflict, late POST after fence, cancellation during lost POST, UID-precondition failures, retained debug vs cleanup and overlapping tasks/workers sharing a run ID. Cover direct calls and absent active run IDs |
| `test_binding_rejects_replacement_before_effects` | Replace a Pod after name resolution and restart a container in place with delayed kubelet status. Neither operation nor connect sends the HEADER to a different instance. Inject router follow-up misrouting with reused PID; daemon auth fails |
| `test_connection_terminal_and_workdir` | Both transports with a local raw PTY, sizes and resize, unusual bytes, cancellation and missing shell diagnostics. Exercise a configured shell-less app for exec and connect without rebuilding it, and a PID 1 that changes cwd. Assert both relative and absolute paths and a custom launcher path |
| `test_warm_observation_and_sample_injection` | Observe the exact Sandbox/Pod UID before POST; cover missing/stale evidence, unknown provenance, wrong owner, strict rejection, record mode and all failed sample outcomes. Assert actual claim fields absent, config/files injected after bind, active controller flags, live warm/cold labels and readiness barrier |
| `test_websocket_status_and_negotiation` | Both supported subprotocols, proxy/TLS and refresh, split channel bytes, reason NonZeroExitCode versus cause ExitCode, and RESULT-before-Status behavior |
| `test_inspect_lifecycle_and_errors` | Validate re-entrant task init, default-first result, typed errno/codec/CRLF outcomes and cleanup. Run the current config validators in the Python unit suite |

Fix flaky tests before treating them as gate evidence.

## 18. Packaging and upstream

- **Standalone distribution:** `trialpool` (this repository).
  `setuptools_scm` uses the repository root and `vX.Y.Z` tags.
- **Upstream drop-in** at `clients/integrations/inspect/`:
  - distribution `k8s-agent-sandbox-inspect` and import package
    `k8s_agent_sandbox_inspect`, following the Harbor integration;
    `setuptools_scm` `root = "../../.."` with agent-sandbox's tags;
  - the Inspect entry point registers the provider as `agent-sandbox` and
    keeps `trialpool` as an alias, so task code written for the standalone
    package keeps working;
  - `.github/` is not copied. The suite is added to upstream's
    `dev/tools/test-unit`, and license headers come from
    `dev/tools/fix-boilerplate`;
  - upstream's PyPI workflow builds only the SDK today. The PR proposes
    adding this package, which is the maintainers' call. Until then, users
    install the standalone distribution;
  - the launcher moves to `clients/integrations/inspect/launcher/`, or
    `packages/` if the maintainers prefer, and is built by upstream's image
    pipeline.
- **Dependencies.** Every directly imported package is declared:
  - `inspect_ai>=0.3.295,<0.4` and `anyio>=4.14.2,<5`;
  - `k8s-agent-sandbox[async,grpc]>=1.0.13,<2`;
  - `kubernetes_asyncio>=34.3.3,<37` and `aiohttp>=3.14,<4`;
  - `grpcio>=1.83`;
  - `pydantic>=2.13` and `pyyaml>=6.0.1`;
  - `opentelemetry-api>=1.44,<2` and `prometheus-client>=0.20`.

  Each floor is the lowest version that resolves together with the others,
  so the declared ranges are the tested ranges. The one exception is
  `kubernetes_asyncio`, whose floor is behavioural: releases before 34.3
  log a failed exec credential plugin and fall back to the stale token,
  where later ones raise, which section 9 relies on (34.3.0 to 34.3.2 are
  yanked). CI tests both the lowest
  direct versions (`uv --resolution lowest-direct`) and the latest, and
  `constraints/tested.txt` records the latest pin set that passed.
- **Console script:** `trialpool = trialpool.cli:main`, with `gc`, `connect`
  and `template check`.
- **CI packaging checks:**
  - build the sdist and wheel, install the wheel in a fresh virtual
    environment outside the checkout, and verify the Inspect entry point and
    the console script;
  - build the nested layout (copied into a scratch
    `clients/integrations/inspect` inside a tagged git repository) and verify
    its version and entry points the same way.
- **License:** Apache-2.0, with the license file in both distributions.

## 19. Decisions on earlier open questions

1. **`pool_miss`** defaults to `error` (section 11.5).
2. **A `default_user` that cannot be enforced** fails `sample_init` (fail
   closed). An explicit `user` that cannot be honored raises per call, before
   any I/O.
3. **`no_new_privs`** is on by default for non-root calls, and the `setuid`
   profile turns it off.
4. **A missing `cwd`** returns a failed `ExecResult` with 127 (Docker parity)
   and a diagnostic. A relative `cwd` resolves against the sample working
   directory.
5. **Numeric users** are supported when they map to a passwd entry. A UID
   with no passwd entry raises `SandboxUserUnsupportedError` before any I/O.
   Supporting those needs an explicit group and `HOME` policy first.

## 20. Open items by gate

| Gate | Open work |
| --- | --- |
| `TP-G3-warmpool` | Claims, holder Leases, binding, rollback and GC (12); the provider (12.9); warm-pool evidence and sample injection (11); the router transport and its manifests, with `appProtocol: kubernetes.io/h2c` on the Gateway backend port (10); deploy manifests and the kind CI job; Inspect's self-check over both transports through the provider, including unsupported-user and file-error cases. |
| `trialpool connect` | Host side of connect mode (PTY bytes, RESIZE, the CLI session) over both transports. The launcher side exists; the host core implements exec, read, write and probe. Inspect calls `connection()` for every environment as each sample starts (2.1), so the probe and record it requires must not slow sample start. |
| Telemetry/benchmark | Implement and verify the durable attempt journal and timing/denominator instrumentation (15), including driver crash and disabled sample log. |
| Phase 2 benchmarks | Freeze `benchmarks/PROTOCOL.md` before cloud spend with per-arm timing, verified Kueue/gVisor/Spot placement, explicit baseline and speedup, intentional cold mode, CI and teardown controls, and time/cost denominators for misses and interrupted runs (16). |
| Upstream packaging | Build and fresh-install the renamed distribution/import package and test both provider registrations, CLI/extras, license/typing/test exclusion and runtime imports at lowest-direct pins (18). |
| Warden implementation and release | Verify every protected route's effective filter and conflict behavior plus authenticated CheckRequest header and raw byte fidelity. See Warden's requirement 2 release acceptance. |
