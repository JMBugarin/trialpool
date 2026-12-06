# End-to-end suites

Inspect's conformance suite (`inspect_ai.util._sandbox.self_check`),
unchanged, plus Trialpool's own contract tests, against a kind cluster, for
each transport and image configuration. See DESIGN.md, section 17.

The provider and lifecycle suites (`test_provider_podexec.py`,
`test_lifecycle_kind.py`) claim from `SandboxWarmPool`s through the
agent-sandbox controller and run the cleanup commands as an operator does.
