# threads3 Developer Guides

Practical guidance for the post-0.5 core:

1. [Choosing the Right Layer (`deep` vs `agent` vs `durable`/`flow`)](#1-choosing-the-right-layer)
2. [Production Persistence, Multi-Replica Locking & Side-Effect Safety](#2-production-persistence-multi-replica-locking--side-effect-safety)
3. [Debugging Prompts, Middleware Order & Tool Calls](#3-debugging-prompts-middleware-order--tool-calls)
4. [Writing Durable Middleware](#4-writing-durable-middleware)

---

## 1. Choosing the Right Layer

Start at the highest layer that fits; every layer is implemented on the one below it:

| Start with | Pick it when… | Drop down when… |
|---|---|---|
| **`deep`** (`deep.Open` / `deep.New`) | You want a complete agent with planning, file tools, sub-agents, compaction, skills, memory and approval handling. | Replace or disable built-in middleware (`deep.WithMiddleware`, `deep.WithoutMiddleware`) or configure one declaratively with `deep.NewConfig`. |
| **`agent`** (`agent.New`) | You want the durable model ↔ tool loop without filesystem or planning batteries, with onion middleware (`agent.ModelWrapper`, `agent.ToolWrapper`). | Implement custom middleware or drive resume/reconcile yourself with `Agent.Resume` and `Agent.Reconcile`. |
| **`flow`** (`flow.NewStateGraph`) | You need a typed state-machine workflow: explicit nodes, reducers, conditional routing, fan-out (`AddSendEdges`) and keyed interrupts. | Use `flow.DurableContext` inside a node for nested exactly-once effects. |
| **`durable`** (`durable.Run`) | You need full control over deterministic workflow code: memoized steps, awaits, effects, concurrency and child threads. | Use `log` directly only for storage projections, not for workflow execution. |

### Example: an agent inside a deterministic flow

```go
g := flow.NewStateGraph[ReviewState]().
	AddNode("analyze", func(ctx context.Context, s ReviewState) (ReviewState, error) {
		res, err := analyzer.Chat(ctx, s.Thread+"/analyze", s.PRDiff)
		if err != nil {
			return ReviewState{}, err
		}
		return ReviewState{Summary: res.Text()}, nil
	}).
	AddCommandNode("approve", func(ctx context.Context, s ReviewState) (*flow.Command, error) {
		ok, err := flow.InterruptAs[bool](ctx, "approve", s.Summary)
		if err != nil {
			return nil, err
		}
		return flow.Update(flow.Field("approved", ok)), nil
	}).
	AddEdge(flow.START, "analyze").
	AddEdge("analyze", "approve")
```

The analysis node is memoized as a durable step. If the approval interrupt suspends the thread or the process restarts, replay does not repeat the model analysis.

---

## 2. Production Persistence, Multi-Replica Locking & Side-Effect Safety

### In-memory default vs durable storage

The core module has no database driver dependency. Agents default to in-memory threads; production threads should use an append-only `log.Store`:

| Deployment | Store construction | Cross-process locking |
|---|---|---|
| Single process / local files | `log.NewJSONL(dir)` | flock plus the in-process owner map |
| Multi-replica service | `log.NewSQL(db, dialect, scope)` over the SQLite/PostgreSQL/MySQL integration's `SQLDB` bridge | database lease rows |

```go
st, _ := postgres.Open(ctx, dsn)
sqldb, dialect := st.SQLDB()
threads, _ := log.NewSQL(sqldb, dialect, "tenant-a")
a, err := deep.Open("openai:gpt-5",
	deep.WithSessionStore(threads),
	deep.WithMultitask(durable.MultitaskEnqueue),
)
```

`log.WithSQLKey` encrypts entry payloads at rest while keeping ids and branch structure usable. Sub-agent threads use the same store automatically.

### Concurrent invocations on one thread

The write handle is the thread lock. `durable.MultitaskEnqueue` waits for the current owner; `durable.MultitaskReject` returns `durable.ErrThreadBusy` immediately. In `deep`, configure this with `deep.WithMultitask`; in a custom durable workflow use `durable.WithMultitask`.

### Exactly-once tools and outcome-unknown recovery

Finished tool calls are memoized and never run twice. Non-idempotent external tools (`tool.External`, or a write tool not marked idempotent) run through `durable.Effect`:

1. the effect start is flushed before the side effect runs;
2. if the process crashes before the outcome is committed, replay pauses as outcome-unknown instead of blindly rerunning it;
3. after checking the external system, call `Agent.Reconcile` with `durable.Verdict{Applied: true}` (or `false` to rerun).

```go
if res.Interrupted() {
	for _, p := range res.Pending {
		if p.Unknown {
			res, err = a.Reconcile(ctx, thread, p.Key, durable.Verdict{Applied: true, Note: "verified upstream"})
		}
	}
}
```

For custom workflows, use `durable.Effect` directly and reconcile with `durable.Reconcile`.

---

## 3. Debugging Prompts, Middleware Order & Tool Calls

### Inspect the deep middleware chain

`deep.Agent.Chain` returns the active middleware names in execution order:

```go
for i, entry := range a.Chain().Entries {
	log.Printf("%d. %s", i+1, entry.Name)
}
```

The full built-in stack and replacement rules are in [deep-middleware.md](deep-middleware.md).

### Stream a compact terminal trace

`deep.WithDebug(os.Stderr)` adds a compact human-readable trace writer without changing agent behavior.

### Record exact model I/O

`deep.WithRequestLog()` records successful innermost model requests and replies as `agent.model_exchange` entries in the same append-only thread log. Because they are entries in the branch the model actually used, audits survive retries and forks.

---

## 4. Writing Durable Middleware

`agent` middleware is onion-shaped. Implement `Name` plus `WrapModel` and/or `WrapTool`; copy request or call values before changing them, and keep behavior deterministic across replay:

```go
type redact struct{}

func (redact) Name() string { return "redact" }
func (redact) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		cp := *req
		cp.System += "\nNever reveal secrets."
		return next(ctx, &cp)
	}
}
```

Middleware-owned state that belongs with a tool result must be encoded as log entries and returned in `agent.ToolOutcome.Entries`; it commits atomically with the result. Inside an executing tool, `agent.WriteEntries` is memoized into the same outcome. Runtime metadata is available through `agent.RuntimeOf`.

Check determinism and no in-place mutation with `mwtest.Check`:

```go
func TestRedact(t *testing.T) {
	mwtest.Check(t, redact{})
}
```
