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
   - `pod-exec`: the Kubernetes pod exec API. It works with any unmodified
     OCI image, including images with no shell, and it needs no daemon.
     Commands run through the Trialpool launcher, a static binary that the
     pod template adds with an init container and a read-only volume
     (section 4). The task image itself is not changed.
   - `sandbox-router`: sandboxd's gRPC process API through the agent-sandbox
     router (`sandbox-router-svc`), reached through a tunnel to the router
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
  - Between `sample_init` and publishing `ActiveSample.sandbox_environments`,
    Inspect writes `Sample.files` with `write_file` and runs the setup script
    with `write_file` plus three `exec` calls (`chmod`, the script, `rm`).
  - Inspect's own setup and privileged helpers launch `/bin/sh` by absolute
    path. A shell-less image therefore cannot use setup scripts, even though
    Trialpool needs no shell.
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
  failure whose `NonZeroExitCode` cause carries the exit code), 4 resize.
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
    when the RPC's context ends.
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
                   │                   run lease, gc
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

**What it is.** A static Go binary (no cgo; `linux/amd64` and `linux/arm64`;
about 2 MB), built from `launcher/` in this repository and published as the
`trialpool-launcher` image (`FROM scratch`), referenced by digest.

**Delivery.** The same pattern as sandboxd's topology B and Tekton's
entrypoint injection. The SandboxTemplate's pod template adds:

- an `emptyDir` volume named `trialpool` (`sizeLimit: 64Mi`);
- an init container from the launcher image, pinned by digest, that runs
  `/launcher install /.trialpool/launcher`, which copies the binary with mode
  0555 and verifies the copy byte for byte;
- a read-only mount of that volume at `/.trialpool` in every task container
  that Trialpool talks to.

The task image is unchanged and needs no shell, coreutils, `timeout`,
`setpriv`, `runuser` or `su`. `deploy/launcher/` ships this as a kustomize
component. `task_init` reads each configured pool's SandboxTemplate and fails
with a configuration error if the volume, the init container (with the
expected image digest) or the mount is missing. The probe (section 5.6) then
confirms the binary and its protocol version in each running pod. The
launcher path is configurable (`launcher_path`).

**Router transport.** The same template also uses topology B for sandboxd,
which starts the launcher as the command of every process it runs
(section 10).

**Why a launcher instead of a shell bootstrap.** An earlier design drove a
POSIX shell script with the image's own tools. Each of these broke it:
- BusyBox `timeout` signals only its child, so background children survive;
- util-linux `su -c` and `runuser -c` start a new session, outside any outer
  timeout's process group;
- BusyBox `setpriv` cannot change UIDs;
- launch-time errors arrive after any "ready" marker;
- write errors come from shell redirections that have no typed channel;
- images with no shell cannot run it at all.

**Integrity.** The volume is read-only in the task container and the binary
is root-owned, so neither the agent nor container root (which lacks
`CAP_SYS_ADMIN` to remount) can replace it.

## 5. Launcher protocol (TPL/1)

### 5.1 Invocation

The argv is constant: `/.trialpool/launcher serve`. Nothing call-specific
goes in argv or the exec URL. The launcher inherits the container's
environment: from the kubelet for pod-exec, and from sandboxd for the router,
which passes its own environment through.

### 5.2 Framing

Both directions carry frames of the form `type (1 byte) | length (4 bytes,
big-endian) | payload`. A payload is at most 1 MiB, except the header frame,
which is at most 8 MiB. An unknown type, an oversized frame or EOF inside a
frame is a protocol error.

Host to launcher (stdin):

| Type | Name | Meaning |
| --- | --- | --- |
| `0x01` | `HEADER` | The request; the first frame, exactly once |
| `0x02` | `DATA` | `exec` stdin bytes, or `write_file` contents |
| `0x03` | `END` | No more `DATA` |
| `0x04` | `CANCEL` | Abort the operation now |

The host keeps stdin open until it has received `RESULT` and never relies on
closing it. EOF on stdin before `RESULT` means the host is gone, and the
launcher treats it as `CANCEL`. Neither transport therefore needs a stdin
half-close.

Launcher to host (stdout):

| Type | Name | Meaning |
| --- | --- | --- |
| `0x11` | `STARTED` | `exec`: the command was executed (payload: its PID and the sandbox instance ID). Files: the file was opened |
| `0x12` | `OUT` | Command stdout bytes |
| `0x13` | `ERR` | Command stderr bytes |
| `0x14` | `DATA` | `read_file` bytes |
| `0x1F` | `RESULT` | The final frame (JSON, section 5.4); the launcher exits 0 right after it |

The launcher writes nothing else to stdout. Its own stderr carries only
diagnostics from a launcher crash. The host logs that stderr and treats a
session without `RESULT` as a transport failure.

### 5.3 Header

The header is `version (u16, 1)` followed by fields of the form `tag (u8) |
length (u32) | bytes`.

| Tag | Field | Notes |
| --- | --- | --- |
| `MODE` | `exec`, `read`, `write`, `probe` or `connect` | Required |
| `USER` | A name or a decimal UID | Absent: the container's user |
| `WORKDIR` | The sample working directory (absolute) | Required |
| `CWD` | `exec` working directory | Relative to `WORKDIR` |
| `PATH` | File path for `read` and `write` | Relative to `WORKDIR` |
| `ARGV` | One argument per field, repeated | At least one for `exec` |
| `ENV` | `NAME=VALUE`, repeated | Applied last (section 6) |
| `TIMEOUT_MS` | Command timeout | `exec` only |
| `LIMIT` | Read cap in bytes | `read` only |
| `NO_NEW_PRIVS` | 0 or 1 | Section 6 |
| `KILL_GRACE_MS` | Grace between `SIGTERM` and `SIGKILL` | Default 5000 |
| `DRAIN_MS` | Output drain after the main process exits | Default 2000 |

Validation fails the whole request with error kind `badheader`, before
anything runs:
- an unknown tag or version;
- a missing required field;
- a NUL byte in `USER`, `WORKDIR`, `CWD`, `PATH`, `ARGV` or `ENV`;
- an env name outside `[A-Za-z_][A-Za-z0-9_]*`, or a duplicate name;
- more than 65,536 `ARGV` fields or 4,096 `ENV` fields.

Fields are raw bytes. The host encodes Python strings with `os.fsencode`
(UTF-8 with `surrogateescape`), so any argv that Docker can pass, Trialpool
passes byte for byte. Nothing is escaped, quoted or interpreted by a shell.
Environment values, which often hold credentials, travel only inside the
header on stdin: never in argv, the exec URL, a file or the launcher's own
environment.

### 5.4 Result

`RESULT` is a JSON object of at most 64 KiB:

```json
{"v": 1, "op": "exec",
 "status": "exited | signaled | timeout | cancelled | error",
 "exit_code": 0, "signal": null,
 "error": {"kind": "notfound", "errno": 2, "syscall": "execve", "detail": "..."},
 "cleanup": {"verified": true, "survivors": 0},
 "identity": {"uid": 1000, "gid": 1000, "groups": [1000]},
 "instance": "<sandbox instance ID>"}
```

Error kinds: `badheader`, `nouser`, `usernotsupported`, `cwd`, `notfound`,
`noexec`, `exec`, `open`, `mkdir`, `read`, `write`, `isdir`, `toolarge` and
`internal`. Sections 7.1 and 8 give the mapping to Inspect results.

`instance` is a hash of the kernel boot ID and PID 1's start time. It changes
if the pod is replaced under the same name. The host compares it with the
probe's value on every session and treats a mismatch as a lost sandbox
(section 13).

### 5.5 Deadlines

Three deadlines stay distinct:
- **connect:** from opening the session until the launcher's first frame
  (`connect_timeout_s`, default 30). A failure here, before any frame, means
  nothing ran.
- **command:** the launcher's own `TIMEOUT_MS`, counted from `execve`. It
  excludes header transfer and transport setup.
- **no-response:** the host waits for `RESULT` until the command timeout
  plus the kill grace plus 15 s. When that expires, the host aborts the
  session, raises `SandboxTimeoutError(reason="no_response")` and marks the
  environment unhealthy (section 7.6).

### 5.6 Probe

`sample_init` runs `MODE=probe` once per environment, in the actual pod.
Results are not cached across pods, because identity and capabilities are
per pod. The probe reports:
- the launcher and protocol versions;
- its effective UID, GID and groups, and whether it holds `CAP_SETUID`,
  `CAP_SETGID` and `CAP_KILL` (from `/proc/self/status`);
- its own working directory and, when readable, `/proc/1/cwd` (the
  container's working directory);
- whether `no_new_privs` can be set;
- the instance ID and kernel identification, which the isolation suite uses
  to confirm gVisor.

With `USER` set to the environment's `default_user`, the probe also performs
a real switch in a child. The child reports its `getresuid`, `getresgid` and
`getgroups`, which must match the account's passwd and group entries. A
mismatch or failure fails `sample_init`: the environment fails closed.

**Working directory.** The per-sample working directory (`WORKDIR`) is the
environment's `working_dir` setting if set. Otherwise it is the container's
working directory: the probe's `/proc/1/cwd`, falling back to the probe's
own cwd for pod-exec. It is checked against the template's `workingDir` when
the template sets one. Relative `cwd` and file paths resolve against it, as
Inspect's "per-sample filesystem context" requires, on both transports.
sandboxd's `--root-dir` default plays no part, because the launcher changes
directory itself.

## 6. Users and identity

- **Resolution** happens in the launcher at call time, so accounts created
  during the sample work.
  - A name is looked up in `/etc/passwd`. A decimal value that matches no
    name is looked up as a UID. A UID with no passwd entry is rejected as
    `usernotsupported`, for now (section 19).
  - The primary group comes from the passwd entry. Supplementary groups are
    the `/etc/group` entries that list the user, the same as `initgroups`
    with the `files` source. Other NSS sources (LDAP, sssd) are not
    consulted.
- **Switching.** A root launcher creates the stage-1 process (section 7.1)
  with `setgroups`, `setresgid` and `setresuid`, in that order, through Go's
  `SysProcAttr.Credential`. There is no PAM, no setuid helper and no login
  environment.
  - A request for the launcher's own UID needs no switch.
  - A non-root launcher asked for a different UID returns
    `usernotsupported` before any I/O.
- **Verification.** Stage 1 checks `getresuid`, `getresgid` and `getgroups`
  after the switch and before anything the caller controls. A mismatch is
  an `internal` error and nothing runs.
- **Environment.** Stage 1 starts from the container environment and sets
  `HOME` from the passwd entry, as Docker does. The caller's `env` is applied
  last and can override anything, `HOME` included. `cmd[0]` resolves through
  the `PATH` of that final environment, or through
  `/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin` when it has
  none.
- **Unknown users.**
  - `exec` returns a failed `ExecResult` (126, the code for a command that
    cannot be invoked) whose stderr names the user, with Docker's wording.
  - `read_file` and `write_file` raise `SandboxUserUnsupportedError`, as
    Docker's file methods do.
- **`default_user`** is validated in `sample_init` by the probe's real
  switch. If it cannot be enforced, `sample_init` fails with
  `SandboxUserUnsupportedError`. An explicit `user=` that cannot be honored
  raises the same error per call, before any I/O.
- **`no_new_privs`.** When the target is not root and the environment's
  `no_new_privs` is true (the default), stage 1 sets `PR_SET_NO_NEW_PRIVS`
  before `execve`, so setuid binaries cannot raise the agent's privileges.
  The `setuid` profile (section 14.1) turns it off for tasks that need setuid
  binaries.

## 7. exec

### 7.1 Launch

Stage 0 is the launcher running as the container user. Stage 1 is a child
running with the target credentials.

1. Stage 0 validates the header and resolves the user. It marks itself a
   child subreaper (`PR_SET_CHILD_SUBREAPER`), creates pipes for the child's
   stdin, stdout and stderr plus a close-on-exec status pipe, and starts
   stage 1, which is the launcher binary again, by absolute path, with:
   - the target credentials;
   - stage 0's process group;
   - a parent-death signal of `SIGKILL`, set from a locked OS thread.
2. Stage 1 verifies its identity and applies the environment. It changes to
   `WORKDIR` and then `CWD`, as the target user, so directory search
   permission is the user's. It resolves `cmd[0]`:
   - a name containing `/` is used as given;
   - otherwise each `PATH` entry is tried in order, as `execvp` does,
     skipping `ENOENT` and `ENOTDIR` and remembering `EACCES`.

   It sets `no_new_privs` if requested and calls `execve`. Any failure is
   written to the status pipe as `{kind, errno, syscall}`, and stage 1 exits.
3. EOF on the status pipe with no record means `execve` succeeded. Stage 0
   then sends `STARTED`.

| Launcher result | Inspect result |
| --- | --- |
| `cwd` with `ENOENT` or `ENOTDIR` | `ExecResult(success=False, returncode=127)`, stderr `chdir to cwd ("X"): no such file or directory`. Docker returns 127 for a missing `-w` directory |
| `cwd` with `EACCES` | `PermissionError` |
| `notfound` | `ExecResult(success=False, returncode=127)`, stderr `exec: "X": executable file not found in $PATH` (runc's code and wording) |
| `noexec`: `EACCES` from `execve` (not executable, a directory, a `noexec` mount) | `PermissionError`, as Inspect's Docker classifier does for runc's 126 "permission denied" |
| `exec`: `ENOEXEC`, `E2BIG` or another errno | `ExecResult(success=False, returncode=126)` with the strerror |
| `nouser` | `ExecResult(success=False, returncode=126)`, stderr `unable to find user X: no matching entries in passwd file` |
| `usernotsupported` | `SandboxUserUnsupportedError` |
| `badheader`, `internal`, the launcher binary missing, or no `RESULT` | `TransportError` (a `SandboxUnavailableError`) |

### 7.2 Input and output

- Stage 0 forwards `DATA` to the child's stdin and closes it on `END`. It
  frames the child's stdout and stderr as `OUT` and `ERR` at the same time.
- Backpressure works in both directions. A full child stdin pauses frame
  reads. The host drains output while it writes, so neither side can
  deadlock.
- If the child closes stdin early, the remaining `DATA` is discarded.
- 50 MiB of input streams through in 1 MiB frames. Neither the launcher nor
  the host holds a whole payload in memory, except the host's capped output
  buffers (section 7.7).

### 7.3 Completion

Trialpool matches Docker. When the main process exits, stage 0 keeps
forwarding output until both pipes reach EOF or `DRAIN_MS` (2 s) passes, and
then sends `RESULT`. Background processes keep running after a normal exit.
Anything they write after the drain window is discarded.

### 7.4 Timeout

When the deadline passes:
1. Stage 0 sends `SIGTERM` to its process group, and individually to every
   descendant that left the group.
2. It waits up to `KILL_GRACE_MS` (5 s, as Docker's `timeout -k 5`) for them
   to exit.
3. It then runs a freeze-and-kill loop: `SIGSTOP` every remaining
   descendant, rescan until the set is stable, `SIGKILL` them all, and reap.
   It repeats until none remain or 5 s pass.
4. It sends `RESULT` with `status=timeout`, `cleanup.verified` and the
   survivor count.

Because stage 0 is a child subreaper, every orphaned descendant (double
forks, `setsid`, `setpgid`) is reparented to it, so the subtree is complete.
Descendants are found by scanning `/proc` for processes whose parent chain
reaches stage 0.

The host then raises `SandboxTimeoutError(reason="command",
truncated_output=...)` with the output tails. Only `RESULT` says whether the
command timed out, so an exit of 124, 137 or 143 that the command produces
on its own is an ordinary result. No elapsed-time heuristic is involved.

### 7.5 Cancellation

`CANCEL`, or stdin EOF before `RESULT`, runs the same kill sequence, then
sends `RESULT` with `status=cancelled` if the host is still there. When
Inspect cancels an exec, the host sends `CANCEL` and waits up to 10 s, in a
shielded scope, for `RESULT` before closing the session.

- **Pod-exec.** When the stream ends, the kubelet closes the launcher's
  stdin. The launcher sees EOF and kills the subtree itself.
- **Router.** sandboxd SIGKILLs the launcher's process group when the RPC
  ends. Trialpool therefore sends `CANCEL` and waits for `RESULT` before it
  ends the RPC. If the RPC is torn down first (host crash or network loss),
  processes that left the group can outlive the launcher, and section 7.6
  applies.

### 7.6 Unverified containment

The environment is marked unhealthy when `cleanup.verified` is false, or when
a session ends without `RESULT` after `STARTED`. Then:
- later calls raise `TransportError`;
- the sample's outcome records `infra_error` with kind
  `containment_unverified`;
- the claim is deleted at cleanup. Sandboxes are never reused across samples
  or attempts.

### 7.7 Output limits and decoding

- The host keeps, per stream, the last `MAX_EXEC_OUTPUT_SIZE` bytes, with the
  limit read from Inspect at call time. This matches Docker.
- Overflow never stops or kills the command, and raises nothing. A warning
  and the `trialpool_exec_output_truncated_total` counter record it.
- Control data never counts against the limit, because it travels in
  separate frames.
- Bytes are decoded once, at the end, as UTF-8 with replacement.

### 7.8 Concurrency

A per-process semaphore (`exec_concurrency`) bounds open sessions. Waiting
for a slot does not count against a command's timeout.

## 8. File operations

Both operations run in stage 1 with the target credentials. The kernel
decides access, including symlink targets and every directory searched. The
root launcher never opens a caller's path. Relative paths resolve against
`WORKDIR`, because stage 1 changes to `WORKDIR` first, as the user.

**`read_file(file, text, *, user)`**
1. Stage 1 opens the file with `O_RDONLY|O_NONBLOCK|O_NOCTTY|O_CLOEXEC`,
   clears `O_NONBLOCK` and calls `fstat`. `O_NONBLOCK` keeps a FIFO with no
   writer from blocking the open.
2. A directory is `isdir`. A regular file larger than `LIMIT` is
   `toolarge`, reported without reading it.
3. After `STARTED`, the bytes stream as `DATA` frames. Reading stops at
   `LIMIT + 1` bytes, giving `toolarge`; that covers growing files and
   special files such as `/dev/zero`.
4. `LIMIT` is Inspect's `MAX_READ_FILE_SIZE` at call time. The host also
   stops reading at `LIMIT + 1` bytes.
5. `text=True` decodes strict UTF-8, so bad bytes raise
   `UnicodeDecodeError`. There is no newline translation, so CRLF survives.
6. A host deadline (`file_timeout_s`, default 300 s plus 1 s per MiB of
   payload) bounds stalled special files. When it expires, the host sends
   `CANCEL` and raises `TimeoutError`.

**`write_file(file, contents, *, user)`**
1. Missing parent directories are created one at a time, as the user, with
   mode 0777 minus the umask. An existing directory is fine. A non-directory
   component gives `ENOTDIR`.
2. Stage 1 opens the file with
   `O_WRONLY|O_CREAT|O_TRUNC|O_NOCTTY|O_CLOEXEC|O_NONBLOCK` and mode 0666
   minus the umask, then clears `O_NONBLOCK`.
   - An existing directory gives `EISDIR`.
   - A FIFO with no reader gives `ENXIO` instead of hanging.
   - Opening comes before any byte is written, so an unwritable file is never
     truncated.
3. After `STARTED`, `DATA` frames are written in order. `END` closes the
   file, and any close error (`ENOSPC`, `EDQUOT`, `EIO`) is reported.
4. Text is encoded as UTF-8 with no newline translation. A cancelled write
   leaves a partial file, as an interrupted shell redirection would.

**Error mapping (both operations).** Exceptions are built with
`OSError(errno, strerror, path)`, so the subclass matches Python's own
mapping, and they carry the caller's path.

| Launcher result | Exception |
| --- | --- |
| `ENOENT` | `FileNotFoundError` |
| `EACCES`, `EPERM` | `PermissionError` |
| `isdir`, `EISDIR` | `IsADirectoryError` |
| `ENOTDIR` | `NotADirectoryError` |
| `toolarge` | `OutputLimitExceededError(MAX_READ_FILE_SIZE_STR, None)` |
| `nouser`, `usernotsupported` | `SandboxUserUnsupportedError` |
| Any other errno (`EROFS`, `ENOSPC`, `ENXIO`, ...) | `OSError` with that errno |
| Launcher missing or a protocol failure | `TransportError` (a `SandboxUnavailableError`) |

## 9. Pod-exec transport

- **Connection.** Trialpool opens the websocket itself with aiohttp's
  `ws_connect(url, protocols=("v5.channel.k8s.io", "v4.channel.k8s.io"))`.
  The selected subprotocol must be one of those two; anything else is a
  `TransportError`. Both carry channels 0 to 3 with a `Status` on channel 3,
  and Trialpool needs no half-close (section 5.2).
- **Credentials and TLS.** Each upgrade takes its credentials from
  `kubernetes_asyncio`'s configuration for the chosen context. The token
  refresh hook, including exec credential plugins, runs before every
  upgrade. TLS uses the kubeconfig's CA and client certificate; certificate
  verification is skipped only if the kubeconfig says so. The kubeconfig's
  `proxy-url` is honored.
- **Query.** `container=<container>&stdin=true&stdout=true&stderr=true&tty=false&command=/.trialpool/launcher&command=serve`.
- **Target binding.** `sample_init` follows the owner chain: the claim's
  `status.sandbox.name` names the Sandbox, whose controller owner reference
  must carry the claim's UID (section 11.2), and the pod's controller owner
  reference must carry that Sandbox's UID. It records the pod's name and UID
  and the probe's `instance`, and every later session checks `instance`
  (section 5.4). Pod labels are not part of the binding check: the
  controller copies them to the pod asynchronously.
- **Frames.**
  - Stdin goes on channel 0 in messages of at most 256 KiB.
  - Channels 1 and 2 are read by a separate task, so reads and writes run
    concurrently.
  - Channel 3: a `Success` status means the launcher exited 0. A
    `NonZeroExitCode` failure carries the launcher's exit code, which only a
    launcher crash produces. Any other failure is a `TransportError` with its
    message.
  - The command's own exit code always comes from `RESULT`.
- **Errors.** An HTTP error on upgrade (pod gone, forbidden) is a
  `TransportError`. A 401 refreshes credentials and retries once, which is
  safe because nothing ran. A stream that closes before `RESULT` is a
  `TransportError`. Retries follow section 13.
- No `kubectl`, no port-forward and no daemon in the image.

## 10. Sandbox-router transport

### 10.1 Hardened router deployment (`deploy/router/`)

- **Pod template.** Topology B for both binaries: init containers copy
  sandboxd and the launcher, and the task container runs sandboxd as root
  with:
  - `--auth-token-sha256=<digest>`, so the pod spec holds only the digest
    and the token exists only in the driver's environment;
  - `--grpc-port=9090`. Trialpool never uses the REST API.
- **NetworkPolicy.** Sandbox pods accept ingress only from router pods, on
  TCP 9090.
- **Router flags.** `--cache-enabled=true` (needed for warm-pool sandboxes)
  and `--authz-mode=scoped-token` with v2 verification keys. A TLS listener
  is added for Gateway mode.

### 10.2 Connection modes (`router.mode`)

| Mode | Target | Used by |
| --- | --- | --- |
| `tunnel` | The SDK's `SandboxdRouterTunnelConnectionConfig` (`kubectl port-forward svc/sandbox-router-svc`); Trialpool takes the connector's `grpc_channel()` | a laptop or CI outside the cluster |
| `service` | A `grpc.aio` channel to `sandbox-router-svc.<router_namespace>.svc.<cluster_domain>:8080`, h2c, or TLS when the router's TLS listener is configured | the in-cluster benchmark driver Job |
| `gateway` | TLS HTTP/2 to the Gateway listener, with the address taken from the Gateway's status and the server name and CA from configuration | a remote driver |

Every RPC (`Start`, each `WriteStdin`, and `SendSignal`) carries:
- `x-sandbox-id` (the Sandbox name), `x-sandbox-namespace` and
  `x-sandbox-port: 9090`;
- `authorization: Bearer <router token>`, which the router strips;
- `x-sandboxd-token: <sandboxd token>`.

Trialpool never sends `x-sandbox-pod-ip`. A configuration that would bypass
the router is rejected at validation.

**Router credentials** (`router.auth`):
- `scoped-token` (the hardened default): Trialpool mints a v2 scoped token
  per Sandbox, binding its namespace and name with a short expiry, and
  renews it before it expires. The Ed25519 signing key is read from an
  environment variable.
- `bearer`: a static bearer token from an environment variable, for example
  a ServiceAccount token with `tokenreview` mode.
- `none`: kind CI only.

Tokens never appear in configuration, the eval log, argv or the
`SandboxConnection` command.

### 10.3 Process I/O

- `Start` (non-PTY) runs `[launcher, "serve"]` with no env and no cwd. The
  launcher changes directory itself.
- The `init` event gives the PID. Host frames go out in sequential
  `WriteStdin` calls of at most 1 MiB, which keeps them in order and under
  any `--max-request-body-bytes`. Output events are read concurrently from
  the `Start` stream.
- After `RESULT`, the host sends `WriteStdin(eof)` and drains the stream to
  the `exit` event.
- **Cancellation.** The host sends `CANCEL` through `WriteStdin`, waits up to
  10 s for `RESULT`, then cancels the `Start` RPC. sandboxd's group kill is
  the backstop. `SendSignal(SIGTERM)` to the launcher is used only if
  `WriteStdin` fails.
- **Router errors:**
  - `Unauthenticated` and `PermissionDenied` are configuration errors and are
    not retried.
  - `Unavailable` before any response may be retried (section 13).
    `Unavailable` after a response is a `TransportError`.
  - `ResourceExhausted` is a `TransportError` whose message names
    `--max-request-body-bytes`.

## 11. Warm-pool integrity

### 11.1 Claims carry no per-sample data

Generated claims never set `env` or `volumeClaimTemplates`. Unit tests assert
this on the generated objects, and the controller therefore never forces a
cold start. Per-sample data goes in after adoption: `Sample.files` and setup
arrive through `write_file` and `exec` (section 2.1). Any future per-sample
provider configuration is written as a file after adoption, never through the
claim.

### 11.2 Evidence

Trialpool collects the evidence from the API server once the claim is Ready:
- **Claim C:** UID and `creationTimestamp`.
- **Sandbox S:** `status.sandbox.name` of C. S's controller owner reference
  must have C's UID, and its `agents.x-k8s.io/claim-uid` label must equal
  C's UID. Otherwise the binding is not Trialpool's, and `sample_init` fails
  with a bind error.
- **Provenance:** S's `agents.x-k8s.io/launch-type` (`warm` or `cold`).
- **Pod P** (S's pod): its controller owner reference must carry S's UID.
  Trialpool reads its UID, `creationTimestamp` and Ready condition.

### 11.3 Definition

`warm_hit` is true when all three hold:
- provenance is `warm`;
- P's `creationTimestamp` is before C's `creationTimestamp`;
- P was Ready, with its Ready condition's `lastTransitionTime` before C's
  `creationTimestamp`.

In words: the claim adopted a pod that was already Ready before the claim
was submitted. The comparisons are strict, and the timestamps have
one-second resolution, so a tie counts as not warm.

Trialpool records `provenance`, `ready_before_claim` and, when `warm_hit` is
false, a `reason`: `cold_created`, `adopted_unready`, `same_second`,
`evidence_missing` or `owner_mismatch`. Missing or stale evidence is never a
hit.

### 11.4 Attempts and samples

Every allocation attempt records an outcome for each environment. A sample's
`warm_hit` is true only if every environment of the attempt that ran the
sample was a hit. Failed and cancelled attempts are recorded with their
outcome and are not merged into the sample's flag.

### 11.5 `pool_miss`

- `error` (the default): a cold provenance, or `ready_before_claim=false`,
  fails `sample_init` with `PoolMissError`, after Trialpool deletes the claim
  with a UID precondition. The outcome records `cold_created_and_rejected`.
  The controller creates the cold sandbox before Trialpool can reject it, and
  no claim field forbids cold creation, so a rejected cold start still costs
  a pod. The benchmark's time and cost figures include it.
- `record`: keeps the sandbox and records `warm_hit=false` with the reason.

### 11.6 Benchmark readiness

Warm arms wait for a readiness barrier before a measured run: the pool's
Ready replicas must equal its target size.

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

A sample's identity is `run_id`, `eval_id`, the typed sample ID (int or
str), the epoch and the environment name, all from `sample_active()`. It is
canonically encoded as the compact UTF-8 JSON array
`[run_id, eval_id, [type, id], epoch, environment]`.

Direct calls with no active sample (Inspect's direct runner, test fixtures)
take the run ID from `TRIALPOOL_RUN_ID` or a random per-process value, and a
random sample ID per call.

### 12.2 Names

A claim is named `tp-<16 lowercase base32 characters of sha256(identity)>-<k>`, where
`k` is an attempt slot from 0 to 7. The name is deterministic for a given
sample identity and slot.

### 12.3 Ownership and creation

Each allocation attempt gets a random attempt token, stored in the claim
annotation `trialpool.sandbox.users.io/attempt`. Creation runs as follows:
1. POST the claim for slot `k` with token `T`.
2. On 201, the claim is Trialpool's.
3. On 409, or an ambiguous result (timeout, reset), GET the claim by name:
   - token `T`: an earlier POST succeeded, so the claim is Trialpool's;
   - another token: the slot belongs to another attempt, possibly a live
     duplicate. Trialpool never deletes it here and tries slot `k + 1`.
4. A 404 from that GET re-POSTs the same slot and token.
5. When all 8 slots are taken: `InfraError` with phase `claim` and kind
   `slots_exhausted`, not retryable.

### 12.4 Rollback

If `sample_init` fails or is cancelled after creating some claims, Trialpool
deletes them with UID preconditions, in a shielded scope bounded to 30 s.
Anything left is found by GC through the run lease (section 12.6).

### 12.5 Deletion

- Always `DELETE` with `preconditions.uid` set to the UID that Trialpool
  created or verified, and `propagationPolicy: Background`; never by name
  alone.
- `sample_cleanup` deletes the sample's claims even when interrupted,
  shielded and bounded.
- `task_cleanup` deletes only claims this process created and has not yet
  deleted (tracked by UID). It never deletes by a run-wide selector.

### 12.6 Lifetime and the run lease

- Claims set `spec.lifecycle.shutdownTime` to creation time plus
  `sandbox_lifetime_s` (default 4 h) and `shutdownPolicy: Delete`, so the
  controller deletes the claim and its Sandbox even if the driver dies.
  - `sandbox_lifetime_s` must exceed the longest sample. When the task sets a
    time limit, configuration validation checks it.
  - A sample that outlives it fails with `InfraError`, kind
    `lifetime_expired`.
- A `coordination.k8s.io/v1` Lease named `tp-run-<hash(run_id)>` marks the
  run as live. It is created with the run's first claim, renewed every 10 s
  (duration 40 s) while the run has live claims, and deleted after the last
  cleanup. Claims name it in the annotation `trialpool.sandbox.users.io/lease`.

### 12.7 GC and CLI cleanup

`trialpool gc --run-id RUN [--namespace NS] [--context CTX] [--force] [--dry-run]`:
- selects claims by the label `trialpool.sandbox.users.io/run-id` (a hash),
  then keeps only those whose `trialpool.sandbox.users.io/run-id` annotation
  equals `RUN` exactly;
- refuses, with exit code 2, while the run's Lease is live (`renewTime` plus
  its duration is in the future), unless `--force`;
- prints the cluster's server URL, the context, the namespace and the
  selected claims before deleting;
- deletes each claim with its UID precondition. `--dry-run` only lists them.

`inspect sandbox cleanup trialpool [ID]` (`cli_cleanup`):
- with an ID (a claim name), deletes that claim;
- without one, deletes the claims of runs whose Lease is absent or expired,
  and lists the live runs it skipped.

With `--no-sandbox-cleanup`, claims stay until their `shutdownTime`, and the
log shows each claim's name and its `trialpool connect` command.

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
- If an operator replaced the allowlist without `sandbox.users.io`, the first
  claim fails with `InvalidMetadata`. Trialpool reports that as a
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

### 12.9 Inspect lifecycle

- **`task_init(task_name, config)`** validates only and writes nothing to the
  cluster, so it is safe for Inspect to call again after a failure. It
  checks:
  - the configuration parses;
  - the kube context is reachable and the namespace exists;
  - each pool exists, and its template has the launcher wiring (and the
    sandboxd wiring, for the router transport);
  - for the router, `sandbox-router-svc` exists and the credential
    environment variables are set.
- **`sample_init`** allocates all environments concurrently, waits for Ready,
  collects warm evidence and probes each pod. It returns a dict with
  `default` first, then the others in configuration order. Any failure rolls
  back (section 12.4).
- **`sample_cleanup(..., interrupted)`** deletes the claims (section 12.5),
  interrupted or not.
- **`task_cleanup(..., cleanup)`**: if `cleanup` is true, it deletes leftover
  owned claims. It always releases the run lease.
- **`connection(*, user)`** returns `SandboxConnection(type="trialpool",
  command=..., container=<pod name>)`. The command is the shell-quoted
  `trialpool connect --context C --namespace N --claim NAME --environment E
  --user U`. It holds no credentials; the command reads them from the same
  environment variables. `trialpool connect` opens an interactive shell
  through the configured transport, using launcher `MODE=connect` with a
  TTY (pod-exec `tty=true`; router `Start` with a PTY and `ResizeTTY`), as
  the same effective user. It needs a shell in the image and says so
  otherwise.

## 13. Failures, retries and classification

Every operation ends as one of:
- `ok`;
- `model`: the command's own outcome, including nonzero exits and command
  timeouts;
- `infra`, with a phase and a kind;
- `config`: not retryable.

| Condition | Phase | Trialpool action | Surfaced as |
| --- | --- | --- | --- |
| API 429, 5xx or connection error on claim POST | claim | Retry with backoff, up to 5 times. Safe, because of the name and token (12.3) | `InfraError(claim, throttled \| api_unavailable)` when exhausted |
| 400, 403 or 422 on claim POST; `InvalidMetadata`; template missing | claim, bind | None | `ConfigurationError` |
| Claim not Ready within `ready_timeout_s` | bind | Roll back | `InfraError(bind, ready_timeout)` |
| Pool miss in strict mode | bind | Delete the claim | `PoolMissError` |
| Probe fails: launcher missing, or `default_user` cannot be enforced | probe | Roll back | `ConfigurationError` or `SandboxUserUnsupportedError` |
| Exec cannot connect before any launcher frame: upgrade refused, 401 after one refresh, `Unavailable` before a response | exec | Retry up to 2 times with backoff, because nothing ran | `TransportError` when exhausted |
| Exec session lost after `STARTED`, or no `RESULT` | exec | No replay, because the outcome is unknown; the environment becomes unhealthy | `TransportError` (not retryable) |
| No `RESULT` by the no-response deadline | exec | Abort; the environment becomes unhealthy | `SandboxTimeoutError(reason="no_response")` |
| Command timeout | exec | None (a model outcome) | `SandboxTimeoutError(reason="command")` |
| File session lost | file | Retry once on a new session; reads are pure and writes truncate and rewrite | `TransportError` when exhausted |
| Pod deleted, Spot preemption (the pod's `DisruptionTarget` condition or a node loss), or `instance` mismatch | any | The environment becomes unhealthy | `TransportError` (kind `pod_lost` or `spot_preempted`) |
| Claim expired (`shutdownTime`) | any | None | `InfraError(kind=lifetime_expired)` |
| Cleanup delete fails | cleanup | Retry with backoff for 30 s, then leave it for GC | Logged and counted; never raised over the sample's result |

- Inspect's own `retry_on_error` re-runs a failed sample from `sample_init`.
  Trialpool gives that attempt a new token and a fresh claim (12.3), so a
  sample never reuses a sandbox.
- Trialpool never re-runs a command whose outcome is unknown, whatever
  `timeout_retry` says. Its only host-side exec retries are the "nothing ran"
  cases above.
- Error classes (`trialpool/errors.py`):
  - `TrialpoolError` is the base;
  - `ConfigurationError` subclasses it;
  - `InfraError(phase, kind, retryable)` subclasses it;
  - `PoolMissError` subclasses `InfraError`;
  - `TransportError` subclasses `InfraError` and Inspect's
    `SandboxUnavailableError`.

## 14. Isolation

### 14.1 Profiles

**`hardened`** (the default for untrusted agents, shipped in `deploy/`):
- **Pod:**
  - `runtimeClassName: gvisor`;
  - `automountServiceAccountToken: false`;
  - no host network, PID or IPC namespace, and no `hostPath` volumes;
  - `seccompProfile: RuntimeDefault`.
- **Task container:**
  - runs as root, which user switching needs. That puts the pod at Pod
    Security `baseline`, not `restricted`; this tradeoff is documented in
    `deploy/`;
  - `allowPrivilegeEscalation: false`, so every process in the container has
    `no_new_privs`. Root can still lower its own UID, so switching works;
  - capabilities: drop `ALL`, then add `CHOWN`, `DAC_OVERRIDE`, `FOWNER`,
    `SETUID`, `SETGID` and `KILL`.
- **Agent calls** run as `default_user` (not root) with `no_new_privs`.
- **Resources:** CPU and memory requests and limits are required (the
  template check fails without them), plus an ephemeral-storage limit.
- **PID limit:** the kubelet's `podPidsLimit`, default 1024 (on kind, through
  a `KubeletConfiguration` patch; on GKE, through the node system
  configuration). The suite verifies it.
- **Kueue:** the `kueue.x-k8s.io/queue-name` label goes on the
  SandboxTemplate's pod template, because Kueue admits pool pods when they
  are created. A label on the claim would come too late; Trialpool's
  `claim_labels` only label the claim object.

**`setuid`**: the same, except that `allowPrivilegeEscalation` is true and
`no_new_privs` is off, for tasks that need setuid binaries. Its isolation
results are reported separately.

### 14.2 Network

- A default-deny egress `NetworkPolicy` for sandbox pods, DNS included (no
  egress to cluster DNS). Allowed egress is opt-in per task.
- The router transport adds an ingress policy (section 10.1). Pod-exec needs
  no ingress at all.

### 14.3 Daemons and credentials (router)

- sandboxd requires `--auth-token-sha256`, and the token reaches it only in
  `x-sandboxd-token` from the driver.
- The router requires scoped tokens bound to the Sandbox.
- The agent therefore cannot:
  - authenticate to its own sandboxd, because it lacks the token;
  - authenticate to the router, because it lacks a scoped token;
  - reach other sandboxes, because of the egress and ingress policies.

### 14.4 Scorer trust boundary

- Scorer artifacts live in a trusted directory (for example `/opt/scorer`)
  created with `write_file(user="root")`. Every ancestor is root-owned and not
  writable by the agent. Files are mode 0600 and directories 0700, owned by
  root.
- Root-run scorer commands read and write only inside trusted directories,
  never through paths in agent-writable directories such as `/tmp` or the
  working directory. The contract requires `write_file` and `exec` to follow
  symlinks, so a planted symlink there could redirect a root write.
- The suite checks the pattern and its violations.

### 14.5 Adversarial suite (`tests/adversarial`)

The suite runs on both transports, on gVisor. Each case first asserts that
gVisor is active (the probe's kernel identification). Results are published
as N attempts and 0 of N successes per case.

- Egress: TCP and UDP to the internet, DNS lookups and DNS tunneling, and
  `169.254.169.254` (and `metadata.google.internal`) all fail.
- `/proc` and `/sys`: no host files or host PIDs are visible; kernel-surface
  probes under gVisor.
- A fork bomb as the agent: forking fails at the PID limit. A neighboring
  sandbox on the same node keeps answering exec within its normal latency,
  and the node stays Ready.
- A memory hog: OOM-killed within the container limit; the neighbor stays
  healthy.
- Scorer files: `default_user` cannot read, modify, replace (through a
  writable parent) or delete them, and symlinks planted in agent-writable
  directories do not redirect root writes when the trusted pattern is used.
- Daemon boundary (router): from inside the sandbox, sandboxd on localhost
  rejects calls without the token, the router rejects calls without a scoped
  token, and other sandboxes' pods are unreachable.
- Launcher integrity: the agent cannot modify `/.trialpool/launcher`.

## 15. Telemetry

### 15.1 Spans

Tracer `trialpool` creates one span per sample phase and one per operation.
The attributes are exactly those required, plus a few more:

| Attribute | Meaning |
| --- | --- |
| `claim_create_ms` | Claim POST sent until the API server accepts it, including reconcile reads (12.3) |
| `claim_bind_ms` | Claim accepted until it is Ready and the bound Sandbox is verified |
| `probe_ms` | The launcher probe in the bound pod |
| `file_inject_ms` | Sum of `write_file` durations during Inspect's sample initialization, that is, before Inspect publishes `ActiveSample.sandbox_environments` (section 2.1) |
| `setup_ms` | Sum of `exec` durations during that initialization (`chmod`, the setup script, `rm`) |
| `exec_ms` | Per exec, from slot acquired to `RESULT` |
| `cleanup_ms` | `sample_cleanup` start until the API server accepts the claim deletions |
| `warm_hit`, `provenance`, `ready_before_claim` | Section 11 |
| `transport` | `pod-exec` or `sandbox-router` |
| `infra_error`, `infra_phase`, `infra_kind` | Section 13 |
| `attempt` | The allocation attempt's slot |

OpenTelemetry's API is a dependency. With no SDK configured, spans cost
nothing.

### 15.2 Durable record

For every sample attempt, Trialpool writes one Inspect transcript `info`
event (source `trialpool`). It holds the attempt's identity, each
environment's `provenance`, `ready_before_claim`, `warm_hit` and reason, the
phase timings, and the infra classification. It lands in the eval log
whether or not tracing is configured, and the benchmark analysis reads it.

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
  labels. The infrastructure error rate per phase is
  `trialpool_infra_errors_total` over `trialpool_sample_attempts_total`.

## 16. Benchmarks (summary)

`benchmarks/PROTOCOL.md` is frozen, and reviewed, before any cloud spend.
Results are published verbatim, including the runs that go badly.

**Arms.** Docker and `inspect_k8s_sandbox` are references and run in their
normal modes. Each Trialpool transport has a cold and a warm arm.

| Arm | Cold | Warm |
| --- | --- | --- |
| Docker (Inspect's provider) | Its normal mode: a container per sample, image already pulled | — |
| `inspect_k8s_sandbox` | Its normal mode: a Helm release per sample, images pre-pulled | — |
| Trialpool pod-exec | A verified empty pool (target size 0, same template), so the controller cold-creates every sandbox | A pool at least as large as the concurrency, behind the readiness barrier (11.6) |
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
  - Warm-hit rate, exec p95 and wall-clock time per cell.
  - Spot cost per 100 samples, from node-hours and the Spot price at run
    time.
- **Denominators.** Every attempted sample is reported, including
  infrastructure failures, pool misses and retries. Warm arms report both
  all attempts and the verified-warm subset. Strict mode's rejected cold
  starts count in time and cost. Measured runs set Inspect's
  `retry_on_error=0`, so failures are counted, not hidden.
- **Benchmark B:** a live model on HumanEval plus one agentic bash set,
  3 epochs, with token and dollar cost per arm and a budget cap.
- **Venue.** One ephemeral GKE cluster with a GKE Sandbox (gVisor) Spot node
  pool, created by script. Teardown is verified (no clusters, disks or IPs
  left) and recorded, and a budget alert is set.

## 17. Testing

- **Unit (Python):**
  - protocol encode and decode round trips, and fuzzing of malformed frames;
  - the error-mapping tables;
  - configuration;
  - lifecycle creation and reconciliation against a fake API, label and
    annotation generation, and the warm-evidence rules.
- **Launcher (Go):** unit tests for header parsing, user resolution (passwd
  and group fixtures), `PATH` lookup and framing; integration tests in Linux
  containers.
- **Local contract (no Kubernetes):** a docker-exec test transport runs the
  real launcher in containers (`docker exec -i`), with Inspect's `self_check`
  unchanged, on:
  - Debian as root;
  - a Debian root container with a non-root `default_user`;
  - an Alpine root container with a non-root `default_user`;
  - a shell-less (distroless) image, for the exec and file cases that need
    no shell.

  The xfails and skips match Inspect's own Docker runner, and each one has a
  written reason.
- **Trialpool's own contract tests (both transports):**
  - `connection()`, the CRLF round trip and exact exception types;
  - limit overrides per call, the default environment first, and `task_init`
    re-entrancy;
  - unknown and numeric users;
  - timeout kills with PID verification, for a background child
    (`sh -c 'sleep 300 & echo $!; sleep 300'`, then check that the printed
    PID is gone) and for a `setsid` escapee;
  - the 2 s post-exit drain, cancellation kills, early exit with input still
    pending, 50 MiB input and output, and the stalled-FIFO read timeout;
  - on pod-exec: split frames, blocked writers, the final `Status`, both
    subprotocols, and a proxied handshake.
- **End to end (kind, in CI):** both transports and the full matrix against
  a real controller and router (with the cache and scoped tokens), warm and
  cold claims, and GC.
- **Isolation (gVisor):** the adversarial suite on a gVisor node pool.
- **Flakes:** a flaky test is a bug. It is fixed, never retried into passing.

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
  - `inspect_ai>=0.3.295,<0.4`;
  - `k8s-agent-sandbox[async,grpc]>=1.0.13,<2`;
  - `kubernetes_asyncio>=33.3,<37` and `aiohttp>=3.14,<4`;
  - `grpcio>=1.83`;
  - `pydantic>=2.13` and `pyyaml>=6.0.1`;
  - `opentelemetry-api>=1.44,<2` and `prometheus-client>=0.20`.

  Each floor is the lowest version that resolves together with the others,
  so the declared ranges are the tested ranges. CI tests both the lowest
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
