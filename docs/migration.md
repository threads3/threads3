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
| `context_schema` / runtime `context`, `store` | `kernel.Config.WithContext`, `kernel.GetRuntime`, `kernel.ContextAs[T]`; long-term store `kvstore` |
| Subgraphs | `Graph.AddSubgraph`, `Graph.AddSubgraphMapped` |
| Node `cache_policy` | `kernel.WithCachePolicy` + `kernel.NewMemoryCache` |
| `durability="sync\|async\|exit"` | `kernel.Durability` (`kernel.DurabilitySync`, `kernel.DurabilityAsync`, `kernel.DurabilityExit`) |
| `@entrypoint` / `@task` | `kernel.NewEntrypoint` / `kernel.NewTask` |
| Double texting (Agent Server) | `kernel.WithMultitask` over `storesaver` leases — part of the library |
| LangGraph Studio | `kernel/inspect` (`Agent.ServeInspector` / `cookbook/03-inspector`) |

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

## Persistence: checkpoint options deprecated in favor of session logs (unreleased)

Session-log persistence graduated to stable, and with it the agent persistence matrix converges: `deep.InMemory` for throwaway runs and `deep.WithSessionStore` for everything durable. The kernel-checkpoint paths of `deep` are deprecated and will be removed in a coming release:

| Deprecated | Migrate to |
|---|---|
| `deep.WithStore(st, scope)` | `db, dialect := st.SQLDB()` + `session.NewSQL(db, dialect, scope)` into `deep.WithSessionStore` — same tables, same leases, same database |
| `deep.RegisterDefaultStore` + `deep.WithStateDir(dir)` | `session.NewJSONL(dir)` into `deep.WithSessionStore` (zero-dependency files), or open any store sub-module and bridge with `SQLDB` as above |
| `deep.WithCheckpointer(saver)` | `deep.WithSessionStore` with one of the session stores (`session.NewMemory` / `NewJSONL` / `NewSQL`); a custom `checkpoint.Saver` backend has no session equivalent yet — speak up if you run one |

What changes for a migrated thread:

- **The conversation is the log**: one append-only session per thread holds messages, tool calls, approvals, compactions and retry branches — `session.Load` shows exactly what the model sees, and forks/steers live on branches instead of overwriting history.
- **Leases carry over**: SQL session stores acquire the same database-clock thread leases as `storesaver`, so `WithMultitask` semantics are unchanged across replicas.
- **Projections become derived**: `agentkit.WithCommit` (host writes inside the checkpoint transaction) has no session counterpart — projections read the log instead (`agentkit.WithCommitObserver`, at-least-once with a host cursor; or pure `session.Projection`s), so they must be idempotent and crash-safe on their own.
- **`Graph()` is topology-only** in session mode: history and time travel are the session's own (branches, `session.Fork`) rather than the kernel's checkpoint list.
- **Retention is yours**: checkpoint threads were pruned to `DefaultHistoryLimit`; the append-only log keeps everything. Prune old sessions operationally (`Store.Delete`) until a retention helper lands.
- Threads stored as checkpoints do not convert — start new threads on the session store, or keep both options during the transition (they are exclusive per agent, not per process).

`kernel` checkpoints themselves are **not** deprecated: they remain the execution and persistence model of `kernel` state graphs and `graph` workflows, where state is small key-value data snapshots fit naturally. Only their use as the persistence of conversational agent threads is.

The same convergence reaches the `agentkit` options one layer down (`deep` forwards them):

| Deprecated | Migrate to |
|---|---|
| `agentkit.WithCheckpointer(saver)` | `agentkit.WithSessionStore` — same thread semantics, recovery from the log alone |
| `agentkit.WithCommit[Tx](fn)` | `agentkit.WithCommitObserver(fn)` — at-least-once with replay marks instead of transactional; projections must be idempotent and cursor-tracked (`Commit.EntryID` is the idempotency key). There is no way to share the log's transaction, by design |
| `agentkit.WithHistoryLimit(n)` | (not deprecated — simply a no-op in session mode) nothing yet: the log is append-only. Hosts expire whole sessions operationally (the runtime engine's `SessionMaxAge` does this); bounded in-thread history is an open design, tell us your use case |

Two honest losses to know before migrating an agentkit thread:

- **`kernel/inspect` reads checkpoints only** — the interactive debugger (time travel, fork-with-writes, live runs) does not open session threads. Programmatic audit is *stronger* on sessions (`session.Load` reconstructs every request), but the UI is a checkpoint citizen; a session-native inspector is a candidate, not a commitment.
- **`UpdateState` seeding/time travel** has no direct equivalent: `session.Fork` branches a thread (stronger — the original keeps its history), `agentkit.AppendHost` appends host writes, but surgically repositioning the scheduler is a checkpoint feature. Session-mode `Graph()` fails these calls loud with `agentkit.ErrNoCheckpoints` rather than dropping them silently.


## Upgrading from v0.2.0 to v0.3.0

### Removed → replacement since v0.2.0

| Removed | Use instead |
|---|---|
| `deep.Host`, `deep.Assemble`, `deep.FromDefinition`, `deep.Harnesses`, `deep.NewHarnesses`, `deep.EngineAgent`, `deep.EngineDefinition`, `deep.BackgroundRuns`, `deep.ExtDeep`, `deep.SubAgentTools` | Package `deep/host` (`github.com/threads3/threads3/deep/host`): `host.Host`, `host.Assemble`, `host.FromDefinition`, `host.Harnesses`, `host.NewHarnesses`, `host.EngineAgent`, `host.EngineDefinition`, `host.BackgroundRuns`, `host.ExtDeep`, `host.SubAgentTools` |

### Storage sub-module split since v0.2.0

- `integrations/store/sqlite` and `kernel/checkpoint/sqlite` are now independent Go sub-modules (`github.com/threads3/threads3/integrations/store/sqlite` and `github.com/threads3/threads3/kernel/checkpoint/sqlite`), keeping `modernc.org/sqlite` out of the main module. The `-tags threads3_nosqlite` build tag is no longer needed.
- `deep.New` / `deep.Open` now default to in-memory checkpoints unless you pass `deep.WithCheckpointer` (e.g. `sqlite.Open`), `deep.WithStore`, or register a default file-backed store via `deep.RegisterDefaultStore`.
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

- Engine semantics are agentkit middleware on the engine's loop: budgets (`prebuilt.Budget`), policy and approvals (`prebuilt.Policy`), tool hooks (`prebuilt.Hooks`), steering (`agentkit.WithSteering`), projections into the domain tables (`agentkit.WithCommit`). The `runtime.Engine` API, events, approvals, recovery and multi-instance behaviour are unchanged.
- The engine's file tools are deep's implementation in the coding dialect (`deep.CodingFileTools`, `deep.CodingTools`); names and arguments are the same as before.
- Context compaction can be tuned per agent with `agent.Definition.Compaction` (window share and an optional token trigger); it cannot be turned off per agent.
