# Security Policy

## Reporting a Vulnerability

Please do **not** report security vulnerabilities through public GitHub issues.

Report vulnerabilities privately using GitHub Security Advisories (the **Security → Advisories → Report a vulnerability** flow on the repository) or contact the maintainers directly. Include:

- A description of the issue and its impact.
- Minimal reproduction steps or a proof of concept.
- The affected package(s) and Go version.

We aim to acknowledge reports within 3 business days and coordinate a fix before public disclosure.

## Security Model & Invariants

The framework enforces the following invariants; violations are treated as security bugs:

- **Fail-closed sandboxing (`sandbox/`).** When a sandbox mode (`read-only` or `workspace-write`) is requested and the host sandbox backend (Seatbelt on macOS, bubblewrap on Linux) is unavailable, execution fails with `capability_missing` and never falls back to unsandboxed local execution.
- **State directory isolation.** Engine state directories (holding server bearer tokens, keys, and session stores) are excluded from file tools (`HiddenPaths` with symlink resolution and `os.Root` confinement) and from sandboxed processes (`DenyRead`).
- **SSRF protection (`netguard/`).** Outbound HTTP helpers validate dial-time IP addresses and block loopback, private, link-local, CGNAT, multicast, and unspecified ranges (including IPv4-mapped IPv6 addresses) unless explicitly opted in.
- **Credentials stay out of state and logs.** Provider API keys are read from environment variables (or host-supplied `model.Authorizer` implementations) and are never persisted to checkpoints, model I/O logs, traces, or error messages.
- **Untrusted middleware restriction (`agentkit.Restrict`).** Third-party or tenant middleware runs under explicit permission grants; unauthorized state writes, model routing, tool grants, or early terminations are reverted and recorded.
- **Model and tool output is data.** Built-in UIs (including `kernel/inspect`) render model and tool outputs strictly as plain text with a restrictive CSP, never as raw HTML.
