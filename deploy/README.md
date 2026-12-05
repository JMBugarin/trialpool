# Manifests

Planned (DESIGN.md, sections 4, 10, 11 and 14):

- `launcher/`: a kustomize component that adds the launcher init container,
  its `emptyDir` volume and the read-only mount to a `SandboxTemplate`.
- `controller/`: tuned agent-sandbox controller flags (a positive
  `--kube-api-qps` with `--kube-api-burst`, batch size, refill rate, and
  `--sandbox-warm-pool-replenish-delay=0`).
- `templates/`: `SandboxTemplate` and `SandboxWarmPool` examples for both
  transports.
- `router/`: the hardened router deployment: sandboxd with
  `--auth-token-sha256`, the router with its cache and scoped tokens, and the
  ingress policy.
- `isolation/`: the `hardened` and `setuid` profiles, the gVisor
  `RuntimeClass`, the default-deny egress `NetworkPolicy`, Kueue queues and
  the PID limit.
