# agent — agent notes

`agent` is the durable conversational loop directly above `durable`. It may import `durable`, `log`, `model`, `tool` and `schema`; it must not import `agentkit`, `deep`, `graph`, `kernel`, `store` or integration packages. The pre-existing serializable `Definition` API stays in this package during the migration.

## Invariants

- The loop is framework-written durable workflow code. Conversation writes that belong to a model or tool-result step use `durable.StepEntries`, so the visible message and the memoized execution record commit atomically or not at all.
- A thread is one continuous execution. After each final assistant answer it enters the next input `Await`; completing the loop would make later user input impossible because durable completion is terminal.
- Build every model request inside the model step body. Request construction outside the memoized step would replay against a log that already contains future entries.
- Tool calls are validated before execution. Idempotent tools execute in `durable.Step`; every other tool executes in `durable.Effect`. Result messages are written only after all futures for that assistant reply have durable outcomes, in the original call order.
- Middleware is the onion interfaces in `middleware.go`; wrappers must be deterministic and must not mutate requests or calls in place. The first configured middleware is outermost. `ToolOutcome.Entries` are the only middleware state writes tied to a tool result: they commit in the same `tool-results` batch, never in a separate earlier step. `PromptContext.Entries` is the branch path for state-aware prompt projection.
- Tests use `integrations/model/fake` and in-memory or JSONL logs only; they must not touch the real home directory.
