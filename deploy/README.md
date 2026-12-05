# Manifests

Planned (DESIGN.md, sections 8, 9 and 11):

- `controller/`: tuned agent-sandbox controller flags.
- `templates/`: `SandboxTemplate` and `SandboxWarmPool` examples for both
  transports, including the sandboxd binary injection for `sandbox-router`.
- `isolation/`: gVisor `RuntimeClass`, default-deny egress `NetworkPolicy`
  and Kueue queues.
