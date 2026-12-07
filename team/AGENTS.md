# team — agent notes

Multi-agent composition directly above `agent`: delegation tools, same-thread transfer routing, durable workflow helpers and typed tasks. Read `../agent/AGENTS.md` and `../durable/AGENTS.md` first. `team` may import agent/durable/log/model/tool/schema; it must not import deep/flow/store/ext/integrations.

## Invariants

- Delegated agents always run on isolated child threads. Inputs are keyed so a retried durable step does not duplicate a logical delegation.
- `AgentTool` is idempotent at the orchestration boundary because the child input key deduplicates retries. Pending child approvals propagate as `PendingAgent` inside durable runs; outside durable runs they are returned with the child thread for explicit recovery.
- `Transfer` is same-thread only. The transfer tool writes history rewrites plus `team.handoff` atomically through `agent.WriteEntries` and sets `tool.Result.EndTurn`; `Router` is the control plane that reads handoffs and dispatches later input. Cross-thread delegation uses `AgentTool`.
- Workflow helpers are durable functions, not ordinary goroutine orchestration. Agent invocations are memoized steps; child thread names are deterministic. Nested loop iterations execute in nested durable scopes.
- `Task[T]` requires an agent already configured with structured output compatible with `T` (`OutputSchema[T]`). Guardrails are deterministic validation except `LLMJudge`, whose model call belongs inside the memoized validation step.
