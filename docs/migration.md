# Migration guide

Two audiences:

1. [Coming from LangGraph, LangChain or Deep Agents (Python)](#coming-from-langgraph-langchain-or-deep-agents) — where each concept lives in threads3.
2. [Upgrading threads3 code written before the rewrite](#upgrading-from-the-pre-rewrite-threads3-apis) (design 23: kernel → agentkit → deep, the engine on agentkit) — what was removed and what replaces it.

Every Go identifier in this guide is checked against the source by `internal/doccheck` (`go test ./internal/doccheck`); the "Removed" column must not exist any more.

## Coming from LangGraph, LangChain or Deep Agents

The three layers map one to one: `kernel` is LangGraph, `agentkit` is LangChain's `create_agent`, `deep` is Deep Agents' `create_deep_agent`. Each is built on the one below.

### LangGraph → `kernel`

| LangGraph | threads3 |
|---|---|
| `StateGraph(State)` with `Annotated[..., reducer]` | `kernel.NewStateGraph[S]()` with struct tags `reduce:"append\|sum\|merge"`, or `kernel.New(channels...)` with `kernel.NewChannel` / `kernel.NewReducedChannel` |
| `add_node`, `add_edge`, `add_conditional_edges` | `Graph.AddNode`, `Graph.AddEdge`, `Graph.AddConditionalEdges`; map-reduce with `Graph.AddSendEdges` and `kernel.Send` |
| `Command(update=..., goto=...)`, `Command.PARENT` | `kernel.Command{Update, Goto, Send}`, `kernel.GotoParent` |
| `compile(checkpointer=...)` | `Graph.Compile(kernel.WithCheckpointer(saver))`; savers: `checkpoint.NewMemory`, `sqlite.Open`, `storesaver` (SQLite / PostgreSQL / MySQL) |
| `config={"configurable": {"thread_id": ...}}` | `kernel.Thread("id")` |
| `interrupt(value)` / `Command(resume=...)` | `kernel.Interrupt` / `kernel.InterruptAs[T]` (or keyed `kernel.InterruptFor`), resumed with `kernel.Resume` / `kernel.ResumeEach` |
| `get_state`, `get_state_history`, `update_state` | `Runnable.GetState`, `Runnable.History`, `Runnable.UpdateState` (on a past checkpoint = fork) |
| `stream(stream_mode=...)` | `Runnable.Stream` / `Runnable.Events` (range-over-func, backpressure); custom events with `kernel.Emit` |
| `context_schema` / runtime `context`, `store` | `kernel.Config.WithContext`, `kernel.GetRuntime`, `kernel.ContextAs[T]`; long-term store `kv` |
| Subgraphs | `Graph.AddSubgraph`, `Graph.AddSubgraphMapped` |
| Node `cache_policy` | `kernel.WithCachePolicy` + `kernel.NewMemoryCache` |
| `durability="sync\|async\|exit"` | `kernel.Durability` (`kernel.DurabilitySync`, `kernel.DurabilityAsync`, `kernel.DurabilityExit`) |
| `@entrypoint` / `@task` | `kernel.NewEntrypoint` / `kernel.NewTask` |
| Double texting (Agent Server) | `kernel.WithMultitask` over `storesaver` leases — part of the library |
| LangGraph Studio | `kernel/inspect` (`Agent.ServeInspector`) — the checkpoint panes serve kernel state graphs and workflows; session threads show topology and Model I/O |

Not in LangGraph: `kernel.BeginEffect` marks a side effect that must never run twice; an interrupted one pauses for an applied / rerun verdict (`kernel.Reconcile`). `kernel.OnCommit` commits a node's domain writes in the same transaction as its outcome.

### LangChain `create_agent` → `agentkit`

| LangChain | threads3 |
|---|---|
| `create_agent(model, tools, middleware=[...])` | `agentkit.New(model, agentkit.WithTools(...), agentkit.WithMiddleware(...))` |
| `agent.invoke` / `stream` / `batch` | `Agent.Invoke` / `Agent.Stream` / `Agent.Batch` (`agentkit.Prompt`, `agentkit.Resume`, `agentkit.Continue`) |
| `response_format` | `agentkit.WithOutput[T]()` + `agentkit.Output[T](res)` |
| `AgentMiddleware` with `before_agent`, `before_model`, `after_model`, `after_agent`, `wrap_model_call`, `wrap_tool_call` | `agentkit.Middleware` — implement `agentkit.BeforeAgentHook`, `agentkit.BeforeModelHook`, `agentkit.AfterModelHook`, `agentkit.AfterAgentHook`, `agentkit.WrapModelCallHook`, `agentkit.WrapToolCallHook`; func forms `agentkit.BeforeModel`, `agentkit.AfterModel`, … |
| `jump_to` | `Context.JumpTo` with `agentkit.JumpEnd`, `agentkit.JumpModel`, `agentkit.JumpTools` |
| `@dynamic_prompt` | `agentkit.DynamicPrompt` / `agentkit.DynamicPromptFor` |
| `state_schema` on middleware | `agentkit.NewStateSchema[S]()` |
| `runtime.context`, `runtime.store` | `agentkit.WithContext`, `agentkit.WithStore`, `agentkit.RuntimeOf` |
| Built-in middleware | `agentkit/prebuilt` (README table), e.g. `prebuilt.ToolCallLimit`, `prebuilt.Summarization`, `prebuilt.PII`, `agentkit.HumanInTheLoop`, `agentkit.ModelFallback` |

Not in LangChain: `agentkit.Restrict` runs untrusted (tenant / third-party) middleware under a permission set; `agentkit/mwtest` (`mwtest.Check`) checks that a middleware behaves the same when a thread is recovered or resumed; `agentkit.Stack` orders middleware by `agentkit.Phase` and before/after constraints.

### Deep Agents `create_deep_agent` → `deep`

| Deep Agents | threads3 |
|---|---|
| `create_deep_agent(model, tools, system_prompt, subagents=...)` | `deep.New(model, ...)` / `deep.Open("provider:model", ...)` with `deep.WithTools`, `deep.WithSystemPrompt`, `deep.WithSubAgents` |
| Backends: State, Filesystem, Store, Composite, sandboxes | `deep.StateBackend`, `deep.FilesystemBackend`, `deep.StoreBackend`, `deep.CompositeBackend`, `deep.SandboxBackend` |
| `interrupt_on` | `deep.WithInterruptOn` |
| Async sub-agents | `deep.WithAsyncSubAgents` (`start_async_task`, `check_async_task`, …) |
| Harness profiles | `deep.RegisterProfile`, `deep.LoadProfiles` |
| `stream.subagents` | `deep.ByTask` |

A deep agent built in Go can be served with the engine's durability, approvals and events: `host.EngineDefinition` in package `deep/host` (or `serve.Run` in `github.com/threads3/runtime`).

## Go requirement: 1.26 (unreleased)

The framework now requires Go 1.26 across the main module and every sub-module. Upgrade the toolchain used to build dependents; no source change is required. One dependency reason is `integrations/otel/otelsdk`: OpenTelemetry v1.47.0, which addresses GO-2026-6974, itself requires Go 1.26.

## Package rename: `kernel/kvstore` → `kv` (unreleased)

The long-term key-value store is now independent of the kernel package tree. Rewrite imports and qualifiers:

```go
import "github.com/threads3/threads3/kv"

st := kv.NewMemory(nil)
```

The contract suite moved to `github.com/threads3/threads3/kv/kvtest`, and the SQL adapter to `github.com/threads3/threads3/kv/storekv`. There is no compatibility facade at the old import path. Existing databases do not need migration: the SQL table remains `kernel_store` for compatibility with already-deployed data.

## Package rename: `session` → `log` (unreleased)

The append-only event log's canonical package is now `github.com/threads3/threads3/log`; `github.com/threads3/threads3/log/logtest` replaces `session/sessiontest` for store contracts. This is source-compatible: `session` and `session/sessiontest` still compile because their pre-rename types, constants, variables and functions forward to `log` through type aliases.

Recommended rewrite:

```go
import (
    "github.com/threads3/threads3/log"
    "github.com/threads3/threads3/log/logtest"
)
```

then use `log.` where the code used `session.` and `logtest.` where it used `sessiontest.`. SQL table names, entry types and payloads are unchanged. JSONL format v2 changes physical framing to one JSON array per append batch; opening a v1 log for writing publishes a migrated v2 generation automatically, and readers migrate it in memory. Once v2 is written, older binaries cannot read that log. Higher-level option names such as `agentkit.WithSessionStore` are unchanged in this milestone.

New durable-execution entry types (`log.Step`, `log.Go`, `log.Await`, `log.Resume`, `log.Effect`, `log.Reconcile`, `log.Child`, `log.VersionChange`, `log.Snapshot`) exist only in package `log`; they are the storage vocabulary used by `durable`, not a replacement for `agentkit` yet.

## New execution package: `durable` (unreleased)

Package `durable` is available as a prototype execution layer on top of `log`: `durable.Run` replays deterministic Go functions, `durable.Step` memoizes work, `durable.Await`/`durable.Resume` implement keyed external answers, `durable.Effect`/`durable.Reconcile` protect non-idempotent effects whose outcome is unknown, and `durable.Go`/`durable.Child`/`durable.Version` cover concurrency, child threads and code evolution. `durable.StepEntries` is the atomic batch form of `Step` used by higher layers to commit conversation entries with their memoized step record. `durable.FromContext` recovers the correctly scoped step context even through timeout wrappers, so nested operations stay beneath the step key. Generated operation names must not contain `/` or `#`; `Go` declarations are log entries so structural renames are rejected before replacement side effects execute. A new `Version` gate conservatively selects `min` on any pre-existing unversioned thread, so place it before the first suspension point when new threads must reliably select `max`. Existing `kernel` and `agentkit` APIs are unchanged in this milestone; do not mix the two execution models in one thread. `kernel.NewEntrypoint`/`kernel.NewTask` have no one-to-one replacement yet for independent repeated invocations: a `durable` thread is one continuous execution.


## New agent loop package API (unreleased)

Package `agent` now also contains the prototype durable conversational loop. Use `agent.New(agent.Config{Model, Store, Tools, Middleware})`, `Invoke(ctx, thread, agent.Prompt(...))`, `Resume`, `Reconcile`, `Steer` and `Stream`. Threads are continuous durable executions: when an answer is complete the result is `agent.StatusReady` and the thread is paused at the next input await rather than done. Sending later input to the same thread answers that wait; use `Continue` only to re-run replay/recovery without new input. `Config.RequestLog` records successful innermost model exchanges in the same thread log for debugging. `agent.RequireApproval` is the boolean approval middleware, `agent.NewState[T]` stores typed middleware state in the log, `Config.Output` plus `agent.Output[T]` implements structured output, and `agent/mwtest` checks deterministic non-mutating wrappers.

This API is additive. The existing `agentkit` API remains source-compatible, but its implementation now runs on the same durable execution records; see the next section before upgrading long-lived threads.


## `agentkit` moves to durable execution (unreleased)

The public `agentkit` API is source-compatible: middleware, channels, jumps, approvals, steering, structured output, streaming and `WithSessionStore` keep their meanings. The implementation no longer writes the old in-package `agentkit.result` / `pause` / `journal` scheduler records. It stores kernel-style task outcomes as durable `log.Step` operations, waits as `log.Await`, guarded effects as `log.Effect`, parallel tasks as `log.Go`, and commits every scheduler superstep atomically with its conversation entries and an `agentkit.commit` marker. `Commit.EntryID` is the stable idempotency identity of that marker.

Operational caveat for threads written by v0.4.x: completed conversation entries remain readable and a thread can continue, but the old scheduler records are not interpreted as durable execution state. In-flight approvals, outcome-unknown effects, journaled sub-steps and non-message channel state must be treated as lost when such a thread is first continued by the new implementation. Finish or discard important in-flight threads before upgrading; the roadmap's M5 migration tool is the planned general migration path. New threads written by this version use only the durable records above.

## Declarative `deep.Config` (unreleased)

`deep` now has a declarative configuration form: `deep.NewConfig(deep.Config{Model: m, ...})`, `deep.OpenConfig(spec, cfg)` and `deep.OpenWithConfig(spec, providerOpts, cfg)`. The existing `deep.New(model, opts...)`, `deep.Open(spec, opts...)` and every `With…` option remain source-compatible during the migration, so no change is required. New code should prefer `Config`; map options onto `Config.Files`, `Config.SubAgents`, `Config.Skills`, `Config.Memory`, `Config.Approval`, `Config.Context` and `Config.Persistence` (tools, middleware, MCP servers, extensions, profiles and interpreter have same-named top-level fields). `Config.AgentOptions` remains the escape hatch for agentkit options that have no deep field yet, including generic structured output. The constructor names are `NewConfig`/`OpenConfig` rather than replacing `New`/`Open` because Go cannot overload both signatures without breaking existing calls; the final rename is planned for the breaking M6 milestone. `PersistenceConfig` keeps today's `ModelLog`/`SessionLog` observability knobs because deep still runs through the agentkit compatibility layer; the unified in-thread request log belongs to the later move onto the new `agent` core.

## Typed state graphs and checkpoint migration: `flow` (unreleased)

Package `flow` is the durable replacement for the typed kernel state-graph surface: `flow.NewStateGraph[S]()` keeps struct-field channels and `reduce` tags, `AddNode`, `AddEdge`, `AddConditionalEdges` and `AddSendEdges`, and `Compile` returns a `flow.Runnable[S]` executed on a `log.Store`. Input is `flow.Values` / `Runnable.Input`; execution is `Runnable.Invoke` / `Runnable.Run`; explicit keyed waits use `flow.InterruptAs` and `flow.Resume`; nested side effects use `flow.DurableContext` with `durable.Effect`.

A `flow` durable thread is one workflow instance. Its first normalized input is recorded in the thread, so passing the same input again is idempotent replay while different input fails with `flow.ErrInputConflict` instead of discarding pending work. Continue a paused thread with nil input after `flow.Resume`. Nodes may use `flow.WithRetry`; a final node error is a recorded durable outcome rather than a checkpoint task that is automatically re-executed by a later continue. Kernel-only subgraphs, cache policies, deferred nodes, static before/after interrupts, checkpoint time travel/update-state and graph streaming are not part of the M5 replacement surface.

The migration command is built from the SQLite checkpoint sub-module so the main framework module keeps no SQLite dependency:

```sh
(cd kernel/checkpoint/sqlite && go build -o /tmp/threads3 ./cmd/threads3)
/tmp/threads3 migrate jsonl -dir ./sessions
/tmp/threads3 migrate checkpoints -sqlite ./deep.db -out ./flow-logs
# repeat for selected threads or explicitly accept in-flight re-execution:
/tmp/threads3 migrate checkpoints -sqlite ./deep.db -out ./flow-logs -thread my-thread -in-flight
```

`migrate jsonl` publishes v1 JSONL logs at v2 and is repeatable. `migrate checkpoints` resolves checkpoint delta chains and copies only the latest state into a seeded flow thread; it does not copy checkpoint history, time travel, static interrupts, journals or unfinished task outcomes. Completed threads become completed flow threads without re-running START. Threads with pending checkpoint work are skipped by default; `-in-flight` seeds their pending node list and explicitly accepts that unfinished or partly committed nodes may run again. Threads with deferred checkpoint tasks, kernel subgraph thread IDs, or record-only static interrupt pauses are skipped even then because M5 `flow` has no deferred-node, subgraph, or static-interrupt semantics. Re-running the command reports identical targets as `already`; a target with different contents is an error. Kernel thread IDs unsafe for JSONL paths are mapped to deterministic hash IDs while the source ID is kept in migration metadata. The command covers the SQLite checkpoint saver in M5; encrypted SQLite checkpoint databases are detected and skipped rather than copied as ciphertext (the internal migration API can migrate them when the caller passes a `checkpoint.Encrypted` saver with the key). PostgreSQL/MySQL `storesaver` tables need a later backend-aware migration command, although the internal migration logic is written against `checkpoint.Saver`.

## `deep` moves onto the durable `agent` core (unreleased)

`deep` no longer executes through the agentkit compatibility scheduler. The public constructors keep their names (`deep.New`, `Open`, `NewConfig`, `OpenConfig`), but conversational execution is now package `agent`'s continuous durable loop. The semantic guarantees are intended to carry over: exactly-once tools, outcome-unknown reconciliation, approvals (including nested sub-agent approvals), forks/branches, crash recovery, filesystem permissions and offload, synchronous/asynchronous sub-agents, the interpreter and durable context compaction.

### API mapping

|| Old agentkit-facing form | New form |
|---|---|---|
|| `agentkit.Input` / `deep.Prompt` input | `agent.Input` (`deep.Prompt`, `deep.UserMessages` still build it) |
|| `agentkit.Result` | `agent.Result` (`deep.Result` alias); `res.Text()` and `res.Interrupted()` remain convenience methods |
|| `res.Interrupts` | `res.Pending` plus `deep.Requests(res)` for decoded approvals |
|| `agentkit.ApproveAll/Decide` input | `deep.ApproveAll(res)` / `deep.Decide(res, fn)` answer maps passed to `Resume`, or `a.Approve` / `a.Reject` |
|| outcome-unknown decisions | `a.Continue` then `a.Reconcile(ctx, thread, key, durable.Verdict{...})` |
|| `agentkit.Middleware` | `agent.Middleware` with curry-shaped `WrapModel`/`WrapTool`; deep built-ins return this type |
|| `agentkit.InterruptConfig`, `ApprovalRequest`, `Decision` | the native `deep` types of the same names; decision types are `deep.Approve`, `Edit`, `Reject`, `Respond` |
|| `agentkit.Event` / `ToolEvent` | `agent.Event` / `agent.ToolEvent` (`deep.Event` aliases the agent type) |
|| `kernel.Durability` / `kernel.MultitaskStrategy` | `durable.Durability` / `durable.Multitask` |
|| `WithModelLog`, `WithSessionLog` (deep options) | `deep.WithRequestLog()` (model exchanges are entries in the same thread log) |
|| `agentkit` runtime in skills/store namespaces | `agent.RuntimeOf(ctx)` / `*agent.Runtime` |
|| interpreter middleware | `deep.Interpreter` now returns `agent.Middleware`; nested tool calls use `agent.CallTool` |

`deep.Agent` embeds `*agent.Agent`. For a paused approval use `a.Resume(ctx, thread, deep.ApproveAll(res))`; for ordinary new input use `Invoke`/`Chat`; for replay after a crash use `Continue`; never answer an outcome-unknown effect with approval helpers. `deep.Thread` is a small convenience wrapper, not the old agentkit thread type.

### Behavioral differences

- `Result.Messages` is the model-visible projection. After durable compaction it begins with the summary and retained tail; the complete immutable history remains in `a.Entries`.
- Compaction is durable: summaries are `log.Compaction` entries committed atomically with the assistant reply rather than request-only folding that vanishes after a crash.
- User input can carry application-owned log entries, and input middleware (`agent.InputProcessor`) runs inside the memoized input step. Implementations must be deterministic; any side effect must be idempotent.
- Nested interpreter tool calls are durable operations beneath the calling `eval` operation. They go through the same middleware chain (including approvals) and completed nested calls are not executed again when a script is replayed after an approval pause.
- Thread ids are hierarchical path segments (`parent/task/call`) and may contain only ASCII letters, digits, `_` and `-` in each segment.
- The agentkit facade still exists for source compatibility while the ecosystem migration finishes, but deep no longer depends on it. Its old in-flight scheduler records remain subject to the v0.4.x caveat above.

## Persistence: the kernel-checkpoint thread runtime is retired (unreleased)

Session-log persistence graduated to stable and is now the **only** runtime for conversational threads — the kernel-checkpoint options are removed:

### Removed → replacement (thread persistence)

| Removed | Use instead |
|---|---|
| `deep.WithStore(st, scope)` | `db, dialect := st.SQLDB()` + `session.NewSQL(db, dialect, scope)` into `deep.WithSessionStore` — same tables, same leases, same database |
| `deep.RegisterDefaultStore` + `deep.WithStateDir(dir)` | `session.NewJSONL(dir)` into `deep.WithSessionStore` (zero-dependency files), or open any store sub-module and bridge with `SQLDB` as above |
| `deep.WithCheckpointer(saver)` | `deep.WithSessionStore` with one of the session stores (`session.NewMemory` / `NewJSONL` / `NewSQL`); a custom `checkpoint.Saver` backend has no session equivalent yet — speak up if you run one |
| `deep.InMemory()` | nothing — in-memory sessions are the default |
| `deep.DefaultHistoryLimit` | nothing — the append-only log keeps everything; expire whole sessions operationally (`Store.Delete`, the runtime engine's `SessionMaxAge` sweep) |
| `agentkit.WithCheckpointer(saver)` | `agentkit.WithSessionStore` — same thread semantics, recovery from the log alone (also the default: a bare agent runs on an in-memory session store) |
| `agentkit.WithCommit[Tx](fn)` | `agentkit.WithCommitObserver(fn)` — at-least-once with replay marks instead of transactional; projections must be idempotent and cursor-tracked (`Commit.EntryID` is the idempotency key). There is no way to share the log's transaction, by design |
| `agentkit.WithHistoryLimit(n)` | nothing — the log is append-only; hosts expire whole sessions operationally. Bounded in-thread history is an open design, tell us your use case |
| `deep/host`'s `Host.Saver` | `Host.Sessions` |

What changes for a migrated thread:

- **The conversation is the log**: one append-only session per thread holds messages, tool calls, approvals, compactions and retry branches — `session.Load` shows exactly what the model sees, and forks/steers live on branches instead of overwriting history.
- **Leases carry over**: SQL session stores acquire the same database-clock thread leases as `storesaver`, so `WithMultitask` semantics are unchanged across replicas.
- **Projections become derived**: projections read the log instead of sharing the checkpoint transaction (`agentkit.WithCommitObserver`, at-least-once with a host cursor; or pure `session.Projection`s), so they must be idempotent and crash-safe on their own.
- **`Graph()` is topology-only**: history and time travel are the session's own (branches, `session.Fork`) rather than the kernel's checkpoint list.
- **Retention is yours**: the append-only log keeps everything. Prune old sessions operationally (`Store.Delete`) or use the runtime engine's `SessionMaxAge`.
- Threads stored as checkpoints do not convert — start new threads on the session store.

`kernel` checkpoints themselves are **not** removed: they remain the execution and persistence model of `kernel` state graphs and `graph` workflows, where state is small key-value data snapshots fit naturally — and `kernel/inspect` keeps serving them. Only their use as the persistence of conversational agent threads is retired.

Two honest losses to know before migrating an agent thread:

- **`kernel/inspect` reads checkpoints only** — the interactive debugger (time travel, fork-with-writes, live runs) does not open session threads. Programmatic audit is *stronger* on sessions (`session.Load` reconstructs every request), but the UI is a checkpoint citizen; a session-native inspector is a candidate, not a commitment.
- **`UpdateState` seeding/time travel** has no direct equivalent: `session.Fork` branches a thread (stronger — the original keeps its history), `agentkit.AppendHost` appends host writes, but surgically repositioning the scheduler is a checkpoint feature. `Graph()` fails these calls loud with `agentkit.ErrNoCheckpoints` rather than dropping them silently.

## Upgrading from v0.2.0 to v0.3.0

### Removed → replacement since v0.2.0

| Removed | Use instead |
|---|---|
| `deep.Host`, `deep.Assemble`, `deep.FromDefinition`, `deep.Harnesses`, `deep.NewHarnesses`, `deep.EngineAgent`, `deep.EngineDefinition`, `deep.BackgroundRuns`, `deep.ExtDeep`, `deep.SubAgentTools` | Package `deep/host` (`github.com/threads3/threads3/deep/host`): `host.Host`, `host.Assemble`, `host.FromDefinition`, `host.Harnesses`, `host.NewHarnesses`, `host.EngineAgent`, `host.EngineDefinition`, `host.BackgroundRuns`, `host.ExtDeep`, `host.SubAgentTools` |

### Storage sub-module split since v0.2.0

- `integrations/store/sqlite` and `kernel/checkpoint/sqlite` are now independent Go sub-modules (`github.com/threads3/threads3/integrations/store/sqlite` and `github.com/threads3/threads3/kernel/checkpoint/sqlite`), keeping `modernc.org/sqlite` out of the main module. The `-tags threads3_nosqlite` build tag is no longer needed.
- `deep.New` / `deep.Open` now default to in-memory checkpoints unless you pass a checkpointer option or register a default file-backed store (those checkpoint options were later retired — see the persistence section above).
- Host engine / server packages (`engine`, `server`, `serveapp`, `local`, `govern`, `middleware`, `a2a`, `acp`, `remote`, `trigger`, `cmd/threads3`) moved to the companion module `github.com/threads3/runtime`.

## Upgrading from v0.1.0 to v0.2.0

### Removed → replacement since v0.1.0

| Removed | Use instead |
|---|---|
| package `runtime` (`runtime.Engine`, `runtime.Config`, `runtime.New`, …) | package `engine`, same API: `engine.Engine`, `engine.Config`, `engine.New` — the name no longer shadows the standard library's `runtime`. Rename the import `github.com/threads3/threads3/runtime` → `github.com/threads3/threads3/engine` and the qualifier `runtime.` → `engine.` (`gofmt -r` cannot tell the packages apart; a search-and-replace on files importing the threads3 package does) |
| `deep.InterpreterConfig` | `interpreter.Config` in package `deep/interpreter`: `deep.WithInterpreter(interpreter.New(interpreter.Config{…}))` — the interpreter runtime is linked only by programs that import it |

New since v0.1.0, nothing to change: `provider.OpenWith` (keys, endpoint and HTTP client from code), `model.FromFunc` / `model.NewStream` (custom providers), the contract suites `modeltest.Stream` and `backendtest.Run`, `errors.Is(err, schema.CodeNotFound)`, `otel.Propagate` / `otel.ContextWithParent` / `otel.TraceParent`.

## Upgrading from the pre-rewrite threads3 APIs (companion `runtime` module)

> Note: the multi-tenant `engine`, `govern`, and `middleware` packages referenced in this historical section now live in the companion `github.com/threads3/runtime` module rather than the core `github.com/threads3/threads3` library.

The engine's agent runs now run on agentkit, and agentkit middleware is the only middleware interface. The engine's own middleware interface and its built-ins were removed (the engine package was called `runtime` then; it is `engine` since v0.2); nothing reads the old stored formats (pre-1.0: no data migration — rebuild state directories and databases written by older versions).

### Removed → replacement

| Removed | Use instead |
|---|---|
| `runtime.Middleware` (and its hook interfaces `runtime.BeforeModelHook`, `runtime.WrapModelCallHook`, `runtime.BeforeToolCallHook`, …) | `agentkit.Middleware` with `agentkit.BeforeModelHook`, `agentkit.WrapModelCallHook`, `agentkit.WrapToolCallHook`, … |
| `runtime.ModelCall`, `runtime.ToolCall`, `runtime.ModelNext` | `agentkit.Context` (node hooks), `agentkit.ModelRequest` / `agentkit.ModelHandler` (wrap_model_call), `agentkit.ToolCall` / `agentkit.ToolHandler` (wrap_tool_call) |
| `runtime.AsAgentkit` | nothing to adapt: pass `agentkit.Middleware` directly |
| `runtime.Config.Middleware`, `runtime.Config.DefinitionMiddleware`, `runtime.Engine.SetMiddleware` | `engine.Config.AgentMiddleware`, `engine.Config.DefinitionAgentMiddleware`, `engine.Engine.SetAgentMiddleware` |
| `runtime.Phase`, `runtime.Placement`, `runtime.FailMode` | `agentkit.Phase`, `agentkit.Placement`, `agentkit.FailMode` (`agentkit.WithPlacement`, `agentkit.WithFailMode`) |
| `runtime.HistoryEdit` (history edit proposals) | write the `agentkit.Messages` channel from a node hook (needs the `history_edit` permission under `agentkit.Restrict`) |
| `runtime.SkillsCapability`, `runtime.MemoryCapability` | the engine assembles skills and memory as deep capability middleware from `Definition.Skills` / `engine.Config.Skills` and the memory store |
| `middleware.Stack` | `agentkit.Stack` (`agentkit.NewStack`), or `govern.Config.Stack` |
| `middleware.ToolEmulator` | `prebuilt.ToolEmulator` |
| the runtime implementations behind the `middleware` config types (e.g. the `BeforeModel` of `middleware.TruncateArgs`, `middleware.CompactTool`) | `prebuilt.TruncateArgs`, `prebuilt.CompactTool` — the config types stay and `govern.Config.BuildAgentkit` builds them |
| `middleware.Guard` / `middleware.NewGuard` | `prebuilt.Hooks` (PreToolUse / PostToolUse) and `prebuilt.Policy` |
| `middleware/mwtest` | `agentkit/mwtest` (`mwtest.Check`, `mwtest.Problems`) |
| `runtime/kernelloop.go` (the kernel turn loop) | the engine's loop is agentkit (`engine/agentloop.go`); nothing to call |

`middleware/` keeps only the built-ins' configuration types; `govern.Config.BuildAgentkit` (also `govern.Config.Build`, `govern.Config.BuildChain`) builds them as agentkit middleware. The external middleware protocol (`middleware/v1`) is unchanged on the wire.

### Behaviour that moved

- Engine semantics are agentkit middleware on the engine's loop: budgets (`prebuilt.Budget`), policy and approvals (`prebuilt.Policy`), tool hooks (`prebuilt.Hooks`), steering (`agentkit.WithSteering`), projections into the domain tables (`agentkit.WithCommitObserver`). The `runtime.Engine` API, events, approvals, recovery and multi-instance behaviour are unchanged.
- The engine's file tools are deep's implementation in the coding dialect (`deep.CodingFileTools`, `deep.CodingTools`); names and arguments are the same as before.
- Context compaction can be tuned per agent with `agent.Definition.Compaction` (window share and an optional token trigger); it cannot be turned off per agent.
