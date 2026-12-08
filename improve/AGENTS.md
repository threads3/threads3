# improve — agent notes

Self-improvement composition layer above `log`, `durable`, `evals` and `assets`; callers inject models, targets and stores. Read `../AGENTS.md` first.

## Invariants

- Improvement runs are durable and deterministic across replay: every externally visible or expensive phase is a durable operation, and evidence/candidates are serializable values.
- Candidates are structured `assets.Patch` operations. Never mutate an existing asset version; publication creates a new content-addressed version and labels are the only mutable pointers.
- No regression dataset means proposal-only output, never automatic production publication. Evaluation failures are recorded in the report, not silently bypassed.
- Explicit feedback travels as `improve.signal` log entries. Derived tool/rejection signals are evidence only and must not be rewritten into history.
