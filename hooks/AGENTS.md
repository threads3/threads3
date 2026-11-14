# framework hooks — agent notes

Moved from `framework/AGENTS.md` (read that first).

- `hooks/` — PreToolUse/PostToolUse tool hooks: `hooks.json` (user + sha-pinned project via internal/trustpin `trusted-hooks.json`), `bash -c` commands run outside the sandbox/tx, deny/ask tighten-only, post hooks append `[hook]` output; `runtime.Config.Hooks`, `hook.ran`/`hook.error` events; CLI `threads3 hooks ls|trust`. Declarative per-agent policy: `hooks.Policy` (rules deny/ask on PreToolUse; redact/append/error/truncate on PostToolUse; selectors = tool globs ∪ effect classes; `Validate`/`ParsePolicy`/`NewPolicyRunner`) is parsed from `Definition.Extensions` by a host-provided `runtime.Config.DefinitionHooks` resolver (via `local.Config.Engine`) and merged with the engine-wide runner via `Engine.hooksFor` (strictest Pre wins, Post chains, `PostOutcome.Text` rewrites the stored result); evaluation is in-process, never a shell.
