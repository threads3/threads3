# Developer Guides

Practical, task-oriented guides for building and operating agents with `github.com/threads3/threads3`. For API equivalents coming from LangGraph / LangChain / Deep Agents (Python), see [migration.md](migration.md). For the exact built-in `deep` middleware stack, see [deep-middleware.md](deep-middleware.md).

Every Go identifier in these guides is verified against the source by `internal/doccheck`.

1. [Choosing the Right Layer (`deep` vs `agentkit` vs `kernel`)](#1-choosing-the-right-layer)
2. [Production Persistence, Multi-Replica Locking & Side-Effect Safety](#2-production-persistence-multi-replica-locking--side-effect-safety)
3. [Debugging Prompts, Middleware Order & Tool Calls](#3-debugging-prompts-middleware-order--tool-calls)
4. [Customizing, Ordering & Sandboxing Middleware](#4-customizing-ordering--sandboxing-middleware)

---

## 1. Choosing the Right Layer

All three layers execute on the same durable `kernel` Pregel engine. Start at the highest layer that fits your use case, and drop down only where you need tighter control:

| Start with | Pick it when… | Escape hatch when you outgrow it |
|---|---|---|
| **`deep`** (`deep.Open` / `deep.New`) | You want an autonomous agent with planning, file tools, sub-agents, context compaction, skills, memory, or sandboxes out of the box. | Replace or drop any built-in middleware by name (`deep.WithMiddleware` / `deep.WithoutMiddleware`), or pass low-level options via `deep.WithAgentOptions`. |
| **`agentkit`** (`agentkit.New`) | You want a clean model ↔ tool loop without file/planning overhead, structured output (`agentkit.WithOutput`), or a custom governance middleware chain (`agentkit/prebuilt`). | Embed the `*agentkit.Agent` inside a `kernel` graph node, or build multi-agent workflows with `agentkit/multi` (`multi.NewSwarm`, `multi.ParallelEnsemble`). |
| **`kernel`** (`kernel.NewStateGraph` / `kernel.NewEntrypoint`) | You need deterministic multi-stage pipelines, explicit DAG routing, Map-Reduce fan-out (`Graph.AddSendEdges`), subgraphs (`Graph.AddSubgraph`), timers/external events (`kernel.Sleep`, `kernel.WaitEvent`), or time-travel forks. | Call an `*agentkit.Agent` or `*deep.Agent` inside individual graph nodes, or compile stored JSON workflows via `graph/kernelgraph`. |

### Embedding an agent inside a deterministic `kernel` graph

A common production pattern is using `kernel.NewStateGraph` for deterministic orchestration (fetching context, parallel fan-out, mandatory approval gates, deterministic post-checks) while delegating open-ended reasoning steps to an `agentkit` or `deep` agent:

```go
type ReviewState struct {
	PRDiff  string `json:"pr_diff"`
	Summary string `json:"summary"`
	Posted  bool   `json:"posted"`
}

g := kernel.NewStateGraph[ReviewState]().
	AddNode("analyze", func(ctx context.Context, s ReviewState) (ReviewState, error) {
		// Derive a deterministic child thread ID from the kernel task info.
		info := kernel.Info(ctx)
		res, err := analyzerAgent.Chat(ctx, info.Thread+"/analyze", s.PRDiff)
		if err != nil {
			return ReviewState{}, err
		}
		return ReviewState{Summary: res.Text()}, nil
	}).
	AddNode("approve_and_post", func(ctx context.Context, s ReviewState) (ReviewState, error) {
		ok, err := kernel.InterruptAs[bool](ctx, s.Summary)
		if err != nil {
			return ReviewState{}, err // pauses cleanly; "analyze" will not re-run
		}
		if !ok {
			return ReviewState{Posted: false}, nil
		}
		return ReviewState{Posted: true}, nil
	}).
	AddEdge(kernel.START, "analyze").
	AddEdge("analyze", "approve_and_post")
```

Because `analyze` and `approve_and_post` are separate checkpointed supersteps, pausing for human review or restarting the process never re-runs the LLM analysis step.

---

## 2. Production Persistence, Multi-Replica Locking & Side-Effect Safety

### In-memory default vs durable storage

To keep the core module free of database drivers and CGO dependencies, `kernel`, `agentkit`, and `deep` default to **in-memory** threads. For durable agent threads in production, use the **session log** (the next section) — the checkpoint table below serves `kernel` state graphs and workflows, where checkpoints remain the model:

| Deployment | Sub-module | Wire it with | Cross-process thread locking? |
|---|---|---|---|
| Agent threads (single process, files) | `session` (in the core module) | `session.NewJSONL(dir)` into `deep.WithSessionStore` / `agentkit.WithSessionStore` | **Yes** — flock + in-process owner map |
| Agent threads (multi-replica service) | `github.com/threads3/threads3/integrations/store/postgres` or `.../mysql` (or `.../sqlite`) | `db, dialect := st.SQLDB()` + `session.NewSQL(db, dialect, scope)` into `WithSessionStore` | **Yes** — database lease rows |
| Workflows / state graphs | `github.com/threads3/threads3/kernel/checkpoint/sqlite` or the store integrations | `kernel.WithCheckpointer(saver)` / `storesaver.New(st, scope)` | leases via `storesaver` |

### Session logs: append-only thread persistence (`WithSessionStore`)

Checkpoint savers persist a **snapshot** of the whole thread state per step — the write cost grows linearly with conversation length. `WithSessionStore` runs the thread on an append-only **session log** instead: every model request, tool call, approval, compaction and retry branch is one typed entry, so writes stay constant-size no matter how long the conversation runs. Retries and steered turns live on **branches** of the same log rather than overwriting or duplicating the main line, and recovery is an idempotent replay of entries the projection missed.

```go
import (
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/store/postgres"
	"github.com/threads3/threads3/session"
)

st, _ := postgres.Open(ctx, dsn)          // or integrations/store/sqlite, .../mysql
sqldb, dialect := st.SQLDB()              // bridges the store's own pool — no second pool
sessions, _ := session.NewSQL(sqldb, dialect, "tenant-a")
a, err := deep.Open("openai:gpt-5",
	deep.WithSessionStore(sessions),
	deep.WithMultitask(kernel.MultitaskEnqueue), // session SQL stores lease threads exactly like storesaver
)
```

- **One log per thread**, including deep sub-agents (sync child threads write their own sessions automatically — kept after the run as the audit record of *how* the sub-agent reached its answer).
- **Multi-replica safe**: the SQL store acquires the same database-clock leases as `storesaver`, so `MultitaskEnqueue`/`Reject` semantics carry over unchanged.
- **Encryption at rest**: `session.WithSQLKey(key)` seals entry payloads with AES-256-GCM (`"enc1:…"`) while ids, sequence numbers and branch structure stay readable for operations. Unencrypted entries written before a key was introduced stay readable; a wrong key fails fast on open.
- Kernel checkpoints remain the persistence format for `kernel` state graphs (`graph` workflows), where state is small key-value data snapshots fit naturally — session logs are the architecture for conversational agent threads.

### Controlling concurrent requests on the same thread (`WithMultitask`)

When multiple HTTP workers share a PostgreSQL or MySQL session store, the session's write lease serializes a thread across replicas so two never corrupt the same conversation:

```go
db, dialect := pgStore.SQLDB()
sessions, err := session.NewSQL(db, dialect, "tenant-a")
a, err := deep.Open("openai:gpt-5",
	deep.WithSessionStore(sessions),
	deep.WithMultitask(kernel.MultitaskEnqueue), // wait for the in-flight turn (default), or kernel.MultitaskReject
)
```

- `kernel.MultitaskEnqueue` (default): a second invocation on the same thread waits for the lease.
- `kernel.MultitaskReject`: returns `kernel.ErrThreadBusy` immediately (mapped to HTTP `409 Conflict` by `agenthttp.New`).

### Projecting domain writes (`agentkit.WithCommitObserver`)

If your service projects messages or tool executions into its own tables, register a commit observer: every model and tool step is delivered after its commit is durable, in task order — with replay marks (`Commit.Replay`) when recovery re-delivers, so exactly-once projection is a host cursor keyed on `Commit.EntryID`:

```go
a, err := agentkit.New(m,
	agentkit.WithSessionStore(sess),
	agentkit.WithCommitObserver(func(ctx context.Context, cm agentkit.Commit) error {
		return writeAuditRowIdempotent(ctx, cm.EntryID, cm.Thread, cm.Node, cm.Messages)
	}),
)
```

(The transactional variant `WithCommit` ran inside the checkpoint's SQL transaction; it was removed with the checkpoint persistence of agent threads — a projection can never share the session log's transaction, so idempotency is the honest contract either way. `kernel.OnCommit` remains available for workflow graphs on checkpoints.)

### Handling mid-flight crashes on non-idempotent tools

Finished tool calls never run twice after a crash or approval pause. For non-idempotent external tools (`tool.External` or `tool.EffectExec` without `Idempotent: true`), `agentkit` automatically guards execution with `kernel.BeginEffect`:

- If the process crashes **after** invoking the external API but **before** recording the tool result, the next `agentkit.Continue()` does **not** blindly re-run the tool.
- Instead, the thread pauses with an `agentkit.ApprovalRequest` whose `Kind` is `agentkit.KindOutcomeUnknown`.
- `agentkit.ApproveAll` intentionally leaves unknown-outcome interrupts pending so an operator or reconciliation job can explicitly decide `agentkit.Applied` (mark as applied and skip re-execution) or `agentkit.Rerun` via `a.Decide`:

```go
res, err := a.Invoke(ctx, threadID, agentkit.Continue())
if res.Interrupted() {
	res, err = a.Decide(ctx, threadID, res, func(req agentkit.ApprovalRequest) agentkit.Decision {
		if req.Kind == agentkit.KindOutcomeUnknown {
			// Check the external system (e.g. via idempotency key) before choosing:
			return agentkit.Decision{Type: agentkit.Applied, Message: "verified applied in external system"}
		}
		return agentkit.Decision{Type: agentkit.Approve}
	})
}
```

---

## 3. Debugging Prompts, Middleware Order & Tool Calls

When an agent behaves unexpectedly ("why didn't the model see this tool?", "which middleware modified the system prompt?", "why did summarization fire?"), use four built-in inspection tools in sequence:

### 1. Inspect the active middleware chain (`a.Chain()`)

Check the exact middleware order, registered hooks, exposed tools, and any lint warnings (such as a misspelled hook method signature):

```go
info := a.Chain()
for _, w := range info.Warnings {
	log.Printf("middleware warning: %s", w)
}
for i, e := range info.Entries {
	log.Printf("%d. %s hooks=%v tools=%v fail=%s restricted=%v",
		i+1, e.Name, e.Hooks, e.Tools, e.Fail, e.Restricted)
}
```

### 2. Stream live terminal traces (`WithDebug`)

Attach `agentkit.WithDebug(os.Stderr)` (or `deep.WithDebug(os.Stderr)`) to print compact per-call summaries (model latency, token usage, tool calls, and durations) without modifying your agent logic.

### 3. Capture exact Model I/O and open the Debugger UI (`WithModelLog` + `InspectHandler`)

`agentkit.NewModelLog` records the **final** request sent to the provider (after every `BeforeModel` and `WrapModelCall` middleware ran) along with raw provider HTTP attempts (with credentials stripped). Wire it into the embedded local debugger UI:

```go
mlog := agentkit.NewModelLog(50) // keep last 50 model calls per thread in memory (debug only)
a, err := deep.Open("anthropic:claude-sonnet-4-5",
	deep.WithModelLog(mlog),
)
if err != nil {
	log.Fatal(err)
}
defer a.Close()

// Serve the embedded UI locally (topology SVG, checkpoint timeline, state diffs,
// Model I/O tab, live approval buttons, checkpoint replay & fork):
go func() {
	_ = a.ServeInspector(ctx, "127.0.0.1:7433", inspect.Options{ModelLog: mlog})
}()
```

You can also mount `a.InspectHandler(inspect.Options{ModelLog: mlog})` on an existing `net/http` mux (keep it local-only or behind admin authentication).

### 4. Verify custom middleware under replay (`mwtest.Check`)

Any middleware that runs in a durable graph must produce the same result when a thread recovers or resumes after an interrupt, and must never mutate `ModelRequest` slices/maps in place. Catch both classes of bugs in unit tests:

```go
func TestMyMiddleware(t *testing.T) {
	mwtest.Check(t, myMiddleware)
}
```

---

## 4. Customizing, Ordering & Sandboxing Middleware

### Replacing or disabling built-ins in `deep`

In `deep`, middleware names are keys (see [deep-middleware.md](deep-middleware.md) for the full list):

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5",
	// Replace prompt caching TTL in place:
	deep.WithMiddleware(prebuilt.PromptCaching("1h")),
	// Let refusals trigger ModelFallback instead of ending the run:
	deep.WithMiddleware(
		agentkit.ModelFallback(backupModel),
		prebuilt.ModelRefusal(false),
	),
	// Drop a built-in you do not need (filesystem cannot be dropped):
	deep.WithoutMiddleware(deep.NameTodoList),
)
```

### Composing governance stacks by phase (`agentkit.Stack`)

When combining many `agentkit/prebuilt` and custom middleware, use `agentkit.NewStack` with `agentkit.Phase` constants (`PhaseGuard`, `PhaseBudget`, `PhaseCapability`, `PhaseContext`, `PhaseTool`, `PhaseShape`, `PhaseObserve`) and explicit `After` / `Before` constraints so ordering contradictions fail loudly at startup:

```go
chain, err := agentkit.NewStack(
	agentkit.WithPlacement(prebuilt.PII(piiCfg), agentkit.Placement{Phase: agentkit.PhaseGuard}),
	agentkit.WithPlacement(prebuilt.CostBudget(budgetCfg), agentkit.Placement{Phase: agentkit.PhaseBudget}),
	agentkit.WithPlacement(prebuilt.Summarization(sumCfg), agentkit.Placement{Phase: agentkit.PhaseContext}),
	agentkit.WithPlacement(prebuilt.ToolRetry(retryCfg), agentkit.Placement{Phase: agentkit.PhaseTool}),
	agentkit.WithPlacement(prebuilt.Logging(logCfg), agentkit.Placement{Phase: agentkit.PhaseObserve}),
).Build()
if err != nil {
	log.Fatal(err)
}
a, err := agentkit.New(m, agentkit.WithMiddleware(chain...))
```

Wrap non-critical observability or enrichment middleware with `agentkit.WithFailMode(mw, agentkit.FailOpen)` so an error or panic in that hook emits a note and lets the run continue (default is fail-closed).

### Sandboxing untrusted or tenant-provided middleware (`agentkit.Restrict`)

If your application loads third-party or per-tenant middleware, wrap it with `agentkit.Restrict` to grant only the permissions it actually needs:

```go
safeMW := agentkit.Restrict(
	[]agentkit.Permission{agentkit.PermEditReply}, // can redact/edit replies, cannot route models, grant tools, or rewrite history
	tenantMiddleware,
	agentkit.RefusalsFail(), // optional: fail the step instead of undoing and emitting a middleware_note
)
```

Any unauthorized action (rewriting stored history, injecting tool calls, routing to another model, short-circuiting a tool result) is reverted and recorded as a `middleware_note` event (or failed if `agentkit.RefusalsFail` is passed).
