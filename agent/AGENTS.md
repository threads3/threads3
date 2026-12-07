# agent — agent notes

`agent` is the durable conversational loop directly above `durable`. It may import `durable`, `log`, `model`, `tool` and `schema`; it must not import `deep`, `flow`, `store` or integration packages. The pre-existing serializable `Definition` API stays in this package for host assembly.

## Invariants

- The loop is framework-written durable workflow code. Conversation writes that belong to a model or tool-result step use `durable.StepEntries`, so the visible message and the memoized execution record commit atomically or not at all.
- A thread is one continuous execution. After each final assistant answer it enters the next input `Await`; completing the loop would make later user input impossible because durable completion is terminal.
- Build every model request inside the model step body. Request construction outside the memoized step would replay against a log that already contains future entries.
- `Config.Vault` substitution happens as fresh-execution preparation for the durable operation (resolution failures remain retryable and recorded outcomes replay without the vault); validation and execution happen inside the durable operation. Idempotent tools execute in `durable.Step`; every other tool executes in `durable.Effect`. Exact resolved secret values are redacted before outcomes are memoized. Declared egress policy and middleware-installed sensitive-URL guards are enforced after substitution. Result messages are written only after all futures for that assistant reply have durable outcomes, in the original call order.
- User input defaults to trusted taint while explicit untrusted input is preserved; tool results are recursively untrusted, and assistant output produced after untrusted context is conservatively untrusted.
- Middleware is the onion interfaces in `middleware.go`; wrappers must be deterministic and must not mutate requests or calls in place. The first configured middleware is outermost. `ToolOutcome.Entries` are the only middleware state writes tied to a tool result: they commit in the same `tool-results` batch, never in a separate earlier step. `PromptContext.Entries` is the branch path for state-aware prompt projection.
- Tests use `integrations/model/fake` and in-memory or JSONL logs only; they must not touch the real home directory.
