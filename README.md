# threads3 — durable agents in Go

[![Go Reference](https://pkg.go.dev/badge/github.com/threads3/threads3.svg)](https://pkg.go.dev/github.com/threads3/threads3) [![CI](https://github.com/threads3/threads3/actions/workflows/ci.yml/badge.svg)](https://github.com/threads3/threads3/actions/workflows/ci.yml) [![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

threads3 is a Go framework for building AI agents, from a one-call "deep agent" to hand-written state graphs. It covers the same ground as **Deep Agents**, **LangChain** and **LangGraph**, written in idiomatic Go, with durability built in: threads survive crashes, finished work never runs twice, and human approvals are first-class.

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5", deep.WithTools(search))
if err != nil {
	log.Fatal(err)
}
defer a.Close()
answer, err := a.Run(ctx, "Research Go 1.25 and write a summary to /summary.md")
```

- **Three layers, one engine.** `deep` (batteries included) → `agentkit` (tool-calling agents + middleware) → `kernel` (state graphs). Each layer is built on the one below, so you can drop down whenever you need more control.
- **Durable by design.** Agent threads persist as append-only **thread logs** — one log per thread holds the conversation, tool calls, approvals and compactions, so a crash resumes where it stopped and retries or steered turns live on branches instead of overwriting history (in-memory by default for zero database driver dependencies; plug in SQLite, PostgreSQL or MySQL sub-modules for persistent threads). Each tool call is its own task, so an approval pause or a restart never re-runs a call that already finished. A side effect that was interrupted mid-flight pauses for an "applied / rerun" verdict instead of running twice. State graphs (`kernel`) persist as per-step checkpoints instead — a snapshot shape for workflow state, where a conversation wants a log.
- **Go all the way.** Generics (`Channel[T]`, `StateGraph[S]`, `Output[T]`), `iter.Seq2` streaming, struct tags for state reducers and tool schemas, goroutine pipelines with backpressure, `context` cancellation, and `os.Root`-confined file access.
- **No SDK lock-in.** Anthropic, Gemini and OpenAI-compatible providers (OpenAI, OpenRouter, DeepSeek, Ollama, …) over `net/http`. API keys come from environment variables, or from your code per tenant (`provider.OpenWith`) — never from files.
- **Fast.** On the same machine and in-memory checkpoints, a parallel fan-out costs 10–18 µs per task (LangGraph 1.0: 185–292 µs) and a long agent thread 76–218 µs per turn (LangGraph: 1.4–8.8 ms); see [`tools/bench`](tools/bench).

> Status: pre-1.0. See [Stability](#stability) and the [Documentation Index](docs/README.md):
> - **Guides:** [Developer guides](docs/guides.md) · [`deep` middleware stack reference](docs/deep-middleware.md) · [Migration guide](docs/migration.md)
> - **Examples:** [Cookbook (`01`–`10`)](cookbook/README.md) · [Benchmarks](tools/bench/README.md)

## Install

```sh
go get github.com/threads3/threads3@latest     # Go 1.26+
```

The core module depends only on `jsonschema/v6` and `go.yaml.in/yaml/v3` (extension profiles). Optional heavy integrations and database drivers live in independent sub-modules so you only pull what you use:

| Sub-module | Purpose |
|---|---|
| `github.com/threads3/threads3/kernel/checkpoint/sqlite` | Single-file SQLite checkpointer (`modernc.org/sqlite`) |
| `github.com/threads3/threads3/integrations/store/sqlite` | SQLite `store.Store` backend (`modernc.org/sqlite`) |
| `github.com/threads3/threads3/integrations/store/postgres` | PostgreSQL (+ pgvector) store backend (`pgx/v5`) |
| `github.com/threads3/threads3/integrations/store/mysql` | MySQL 8.4 store backend |
| `github.com/threads3/threads3/deep/interpreter` | Sandboxed QuickJS/WASM code interpreter (`fastschema/qjs`) |
| `github.com/threads3/threads3/rag/pdf` | PDF document loader for `rag` |
| `github.com/threads3/threads3/integrations/otel/otelsdk` | OpenTelemetry SDK TracerProvider / MeterProvider bridge |
| `github.com/threads3/threads3/integrations/sandbox/modal` | Modal remote sandbox driver |

Sub-modules version independently of the core module — install them with `@latest` (or their own `<path>/vX.Y.Z` tag), not the core's version number:

```sh
go get github.com/threads3/threads3/integrations/store/sqlite@latest
```

Try the runnable offline cookbook examples right away (no network or API keys needed by default; pass `-live` with a provider key):

```sh
go run ./cookbook/01-deep-agent
go run ./cookbook/02-kernel-graph
go run ./cookbook/06-http-sse
go run ./cookbook/07-mcp-server
```

## Layer 3 — `deep`: a complete agent in one call

The Go counterpart of Deep Agents' `create_deep_agent`. Out of the box it gives the agent:

| Capability | Built-in middleware | Tools |
|---|---|---|
| Planning | `todo_list` | `todo_write` (plan kept in `deep.Todos`) |
| Files | `filesystem` | `read_file`, `write_file`, `edit_file`, `list_dir`, `glob`, `grep` |
| Delegation | `subagents` | `task` (default `general-purpose` sub-agent; children run in parallel) |
| Long conversations | `summarization` | — (folds old history durably) |
| Skills / memory | `skills`, `memory` | `skill` (SKILL.md, loaded on demand); AGENTS.md files in the prompt |
| Human approval | `human_in_the_loop` | `deep.WithInterruptOn("send_email", "deploy_*")` |

```go
a, err := deep.Open("openai:gpt-5",
	deep.WithSystemPrompt("You are a release manager."),
	deep.WithTools(gitLog, deploy),
	deep.WithSubAgents(deep.SubAgent{Name: "reviewer", Description: "Reviews changelogs", SystemPrompt: "Be strict."}),
	deep.WithSkills("./skills"),
	deep.WithInterruptOn("deploy"),
	deep.WithBackend(deep.FilesystemBackend("./workspace")), // default: files live in the thread state
	// deep.WithSessionStore(sessions),                    // persistent threads: log.NewSQL over your SQLite/PG/MySQL store (default: in-memory)
)
defer a.Close()

res, _ := a.Chat(ctx, "release-42", "Ship v1.4")
if res.Interrupted() { // deploy waits for a human (sub-agents' requests included)
	res, _ = a.Approve(ctx, "release-42", res)
}
fmt.Println(res.Text(), res.Usage().OutputTokens)
```

Passing a middleware whose name matches a built-in replaces that built-in in place, the same rule as in Deep Agents (see the full stack order, thresholds and override options in [`docs/deep-middleware.md`](docs/deep-middleware.md), or inspect any constructed agent's active stack with `a.Chain()`). A code interpreter (Deep Agents' interpreters: JavaScript in a sandboxed QuickJS runtime that calls the agent's tools and sub-agents from code) is opt-in, so programs that do not use it do not link it: `deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"*"}}))` with package `deep/interpreter`. `deep` re-exports the common `agentkit` event kinds, multimodal input helpers (`deep.PromptWith`, `deep.ImageFile`, `deep.PDFFile`, `deep.ImageURL`), and approval helpers (`deep.EventText`, `deep.EventToolStart`, `deep.EventToolResult`, `deep.ApproveAll`, `deep.Output[T]`) so most applications only need to import `deep`. File backends: `StateBackend` (default, checkpointed with the thread), `FilesystemBackend(dir)` (confined to `dir`), `LocalShellBackend(dir, spec)` (plus a sandboxed `execute` tool), `StoreBackend(store, namespace)` (outlives the thread), `SandboxBackend(cfg)` (remote sandboxes) and `CompositeBackend(def, map[prefix]Backend)`; your own implements `backend.Backend` and passes `backendtest.Run`.

### Writing tools

Define typed tools in a few lines with `tool.ReadOnly`, `tool.Write`, `tool.External` (or `tool.New[In, Out]`): the JSON Schema is derived from struct tags (`json`, `desc`, `enum`), `tool.UserError` reports recoverable errors back to the model, and `tool.CallFrom(ctx)` exposes call metadata when needed:

```go
type WeatherIn struct {
	City string `json:"city" desc:"City name"`
}
weather := tool.ReadOnly("weather", "Current weather", func(ctx context.Context, in WeatherIn) (string, error) {
	return "sunny in " + in.City, nil
})
```

## Layer 2 — `agentkit`: agents and middleware

The Go counterpart of LangChain's `create_agent`. You get a model node, one durable task per tool call, and middleware with LangChain's hook names. A middleware takes part in a hook simply by implementing that hook's interface:

```go
a, _ := agentkit.New(m,
	agentkit.WithTools(weather),
	agentkit.WithOutput[Forecast](), // structured answer: agentkit.Output[Forecast](res)
	agentkit.WithMiddleware(
		agentkit.ModelFallback(backupModel),
		prebuilt.ModelCallLimit(prebuilt.ModelCallLimitConfig{Thread: 20}),
		agentkit.BeforeModel("log", func(ctx context.Context, c *agentkit.Context) error {
			slog.Info("model call", "messages", len(c.Messages()))
			return nil
		}),
	))

for ev, err := range a.StreamChat(ctx, "t1", "Weather in Oslo?") {
	switch ev.Kind {
	case agentkit.EventText:
		fmt.Print(ev.Text) // sub-agent tokens arrive too, tagged with ev.Path
	case agentkit.EventToolResult:
		fmt.Printf("\n[%s done in %s]\n", ev.Tool.Name, ev.Tool.Duration)
	}
}
results := a.Batch(ctx, inputs, 4) // concurrent, in input order
```

| Hook interface | When it runs |
|---|---|
| `BeforeAgent` / `AfterAgent` | Once per input (each is its own logged step) |
| `BeforeModel` / `AfterModel` | Around every model call; `c.JumpTo(agentkit.JumpEnd \| JumpModel \| JumpTools)` |
| `WrapModelCall` / `WrapToolCall` | Wraps the call, nested: retry, fallback, approval, caching |
| `Tools()`, `SystemPrompt(state)`, `Channels()` | Capability units: tools, prompt sections, state schema |

Tools can read the agent state with `agentkit.ToolState(ctx)`, write channels with `agentkit.ToolWrites(ctx, ...)`, and end the loop with `agentkit.ToolEnd(ctx)`. Hooks, wrappers and tools also get a `Runtime`: the invocation's context (`a.Invoke(ctx, thread, in, agentkit.WithContext(user))`), the long-term store (`agentkit.WithStore`) and the agent's identity (`agentkit.RuntimeOf(ctx)`).

Prebuilt middleware lives in `agentkit/prebuilt`, named after LangChain's built-ins:

| LangChain | agentkit |
|---|---|
| ToolCallLimit, ModelCallLimit | `prebuilt.ToolCallLimit`, `prebuilt.ModelCallLimit` |
| ToolRetry, ModelRetry, ModelFallback | `prebuilt.ToolRetry`, `agentkit.ModelRetry`, `agentkit.ModelFallback` |
| Tool error handling, ModelRefusal | `prebuilt.ToolError`, `prebuilt.ModelRefusal` |
| Summarization, ContextEditing | `prebuilt.Summarization` (request-only, stored fold), `prebuilt.ContextEditing`, `prebuilt.TruncateArgs`, `prebuilt.CompactTool` |
| LLMToolSelector, tool search | `prebuilt.LLMToolSelector`, `prebuilt.ToolSearch` |
| PII, Rubric, LLMToolEmulator | `prebuilt.PII`, `prebuilt.Rubric`, `prebuilt.ToolEmulator` |
| HumanInTheLoop, prompt caching | `agentkit.HumanInTheLoop`, `prebuilt.PromptCaching` |
| Cost budget, tool & semantic caching | `prebuilt.CostBudget` (`model.DefaultPricing`), `prebuilt.ToolCache`, `prebuilt.SemanticCache` |
| — | `prebuilt.Logging`, `prebuilt.ReplyRedact`, `prebuilt.ReplyCheck`, `prebuilt.KeywordReply`, `prebuilt.RunNotify`, `prebuilt.UnsupportedContent` |

Untrusted middleware (a tenant's, a third party's) runs under `agentkit.Restrict(perms, mw)`: without the permission, ending the run, editing the reply, routing the model, answering a tool call and similar effects are undone and noted. `agentkit/mwtest` checks that a middleware behaves the same when a thread is recovered or resumed.

Additional agent ergonomics & orchestration packages:
- **Session handles, streaming & debugging:** `a.Thread(id)` / `a.NewThread()`, `a.StreamCollect` / `a.StreamChatCollect` (stream events while returning the final `*Result`), `agentkit.StreamOutput[T]` (incremental partial JSON streaming), symmetric `a.Approve` / `a.Reject` / `a.Decide`, `deep.OpenWith` (per-tenant keys/endpoints), `tool.NoArgs` + `min`/`max`/`pattern`/`default` struct tags, `a.Chain()` (active middleware chain introspection), and `agentkit.WithDebug(os.Stderr)`.
- **Multi-agent teams (`agentkit/multi`):** `multi.NewSwarm` (decentralized sticky-handoff specialists on one durable thread) and `multi.ParallelEnsemble` (concurrent multi-model / multi-agent synthesis).
- **Library evaluations (`agentkit/evals`):** `evals.Runner` with concurrent `Pass@k` sampling, deterministic graders (`evals.Contains`, `evals.Trajectory`, `evals.JSONValid`), fail-closed `evals.LLMJudge`, and latency/token/cost summary tables.

## Layer 1 — `kernel`: durable state graphs

The Go counterpart of LangGraph. Nodes read typed state and write updates; reducers fold parallel writes; `Command` and `Send` handle dynamic routing and map-reduce; `Interrupt` pauses a thread for a human.

```go
type State struct {
	Topics []string `json:"topics"`
	Topic  string   `json:"topic"`                   // per-task overlay of a Send
	Drafts []string `json:"drafts" reduce:"append"`  // parallel writes are appended
}

g := kernel.NewStateGraph[State]().
	AddNode("draft", func(ctx context.Context, s State) (State, error) {
		return State{Drafts: []string{"paragraph on " + s.Topic}}, nil
	}).
	AddNode("review", func(ctx context.Context, s State) (State, error) {
		ok, err := kernel.InterruptAs[bool](ctx, "approve?")
		if err != nil {
			return State{}, err // the thread pauses here
		}
		...
	}).
	AddSendEdges(kernel.START, fanOutOverTopics). // one parallel "draft" task per topic
	AddEdge("draft", "review")

saver, _ := sqlite.Open("threads.db")
r, _ := g.Compile(kernel.WithCheckpointer(saver), kernel.WithMaxConcurrency(8))
s, pending, _ := r.Run(ctx, kernel.Thread("doc-1"), r.Input(State{Topics: topics}))
s, _, _ = r.Run(ctx, kernel.Thread("doc-1"), kernel.Resume(true))
```

The kernel also provides:

- **Persistence and recovery.** Each superstep is checkpointed, and each task's outcome is recorded as soon as the task ends. `Invoke(cfg, nil)` resumes after a crash without re-running finished tasks.
- **Time travel.** `History`, `GetState`, `UpdateState` (fork from any checkpoint), and replay from a past checkpoint.
- **Streaming.** `Events` is a range-over-func pipeline with backpressure; `Emit` sends custom events from inside a node.
- **Concurrency.** Tasks in a step run in parallel up to `WithMaxConcurrency`; the first failure cancels its siblings; `RetryPolicy` sets per-node retries.
- **Side-effect safety.** `BeginEffect` marks a side effect that must never run twice. `OnCommit[store.Tx]` commits a node's domain writes in the same transaction as its outcome (with `storesaver`).
- **Durable timers, external events & state upcasting.** `kernel.Sleep` / `kernel.SleepUntil` and `kernel.WaitEvent` / `kernel.WaitEventAs` pause threads without holding goroutines and resume via `kernel.NewScheduler` (`PollOnce` / `Deliver`); `kernel.WithUpcaster` migrates persisted checkpoints across schema or node-name upgrades.
- **Durability modes.** `WithDurability(kernel.DurabilitySync)` (default: every outcome stored as it ends), `DurabilityAsync` (stored in the background while the next step runs) or `DurabilityExit` (stored once, when the invocation ends); also per invocation via `Config.Durability`. Steps with `OnCommit` hooks always commit at once.
- **Debugger.** `a.InspectHandler()` (or `a.ServeInspector(ctx, ":7433")`, wrapping `kernel/inspect.Handler`) serves a debugger UI and JSON API (a small LangGraph Studio): threads, the checkpoint timeline, state with per-step changes, the conversation, Model I/O (automatically wired when built with `WithModelLog`), pending approvals (approve / reject / resume), replay from any checkpoint and forks; `cookbook/03-inspector -serve` is a runnable demo.
- **Savers.** `checkpoint.NewMemory()`, `checkpoint/sqlite`, and `checkpoint/storesaver` (SQLite, PostgreSQL or MySQL through the framework store).
- **One invocation per thread, across processes.** With `storesaver`, a thread holds a lease in the store, so several servers sharing one database never run the same thread at once; a holder that loses its lease cannot write. `WithMultitask` picks what a second invocation does: wait (`MultitaskEnqueue`, default) or fail with `ErrThreadBusy` (`MultitaskReject`). In LangGraph these "double texting" strategies come with the deployment server; here they are part of the library (`agentkit.WithMultitask`, `deep.WithMultitask`).

### Functional API

LangGraph's `@entrypoint` / `@task`: a workflow as one Go function. Each task's result is journaled, so after a pause, a crash or a failure the function runs again and finished tasks answer from the journal.

```go
draft := kernel.NewTask("draft", func(ctx context.Context, topic string) (string, error) { return write(ctx, topic) })
wf, _ := kernel.NewEntrypoint("essay", func(ctx context.Context, topic string) (string, error) {
	text, err := draft.Call(ctx, topic) // or draft.Go(ctx, topic).Wait() for parallel tasks
	if err != nil {
		return "", err
	}
	if ok, err := kernel.InterruptAs[bool](ctx, "publish?"); err != nil || !ok {
		return "", err
	}
	return text, nil
}, kernel.WithCheckpointer(saver))
_, pending, _ := wf.Invoke(ctx, kernel.Thread("essay-1"), "rivers")
out, _, _ := wf.Resume(ctx, kernel.Thread("essay-1"), true) // draft is not written again
```

`kernel.Previous[T](ctx)` returns the thread's last result (short-term memory across invocations).

### Retrieval

`rag` loads documents (text, Markdown, HTML, CSV, JSON/JSONL, whole directories; register more `Loaders`), splits them (`Splitter`), stores chunks in any kernel store (`rag.Index`; ranked by the store's embedder — pgvector on PostgreSQL — or hybrid semantic + BM25 RRF via `Index.SearchHybrid`) and gives agents a `search_documents` tool with numbered, cited passages. `integrations/embedding/openai` is an OpenAI-compatible embeddings client with built-in presets (`openai.Ollama`, `openai.Gemini`, `openai.OpenRouter`, `openai.FromEnv`).

```go
emb, _ := openai.New(openai.Config{APIKey: os.Getenv("OPENAI_API_KEY"), Model: "text-embedding-3-small"})
ix := &rag.Index{Store: kvstore.NewMemory(&kvstore.Index{Embed: emb})}
docs, _ := rag.LoadDir("./docs")
ix.Add(ctx, docs...)
agent, _ := deep.New(model, deep.WithTools(rag.SearchTool(ix, rag.ToolConfig{})))
```

### Declarative workflows

Two ways to build a graph, one engine: write Go against `kernel` (typed channels, nodes, `Command`/`Send`, subgraphs — the LangGraph API; agentkit and deep are built on it), or describe a workflow as data with `graph.Graph` (JSON: what the platform's visual builder stores, validates, versions and diffs) and compile it to the kernel. Pick `kernel` for code-defined graphs, `graph` when the workflow is a stored document. A JSON workflow keeps its own retry/timeout/on_error/cache policies with engine semantics (per-attempt events and call ids, non-retryable error codes, a cache key over the node's config and the state it reads); the cache store is shared: `kernelgraph.CacheOf(kernel.NewMemoryCache(n))` (or any `kernel.Cache`) serves both.

`graph/kernelgraph` compiles a JSON workflow (`graph.Graph`: compute/model/tool/agent/interrupt/parallel/subgraph/map nodes, conditional edges, reducers, retry/timeout/on_error) into a durable kernel graph. Compute nodes run your Go functions; model, tool and agent nodes run through `kernelgraph.Std{Model, Tools, Agents}` (any `model.Model`, `tool.Tool`, or agentkit/deep agent), or through your own `Executor`.

```go
wf, _ := kernelgraph.Compile(g, kernelgraph.Options{Funcs: funcs, Graphs: lookup, Checkpointer: saver})
res, _ := wf.Run(ctx, "order-17", "input text")
if res.Interrupted() {
	res, _ = wf.Resume(ctx, "order-17", kernelgraph.Answer(res, json.RawMessage(`"approved"`)))
}
```

## Models

```go
m, err := provider.Open("anthropic:claude-sonnet-4-5") // "openai:gpt-5", "gemini:gemini-2.5-pro", "ollama:qwen3", "openrouter:vendor/model"
// cloud: "bedrock:us.anthropic.claude-sonnet-4-5-20250929-v1:0", "vertex:gemini-2.5-pro", "vertex:claude-sonnet-4-5@20250929", "azure:<deployment>"
// OpenAI-compatible vendors: "deepseek:deepseek-flash", "qwen:qwen-plus", "kimi:kimi-k3.1-pro", "glm:glm-5.3"
```

| Variable | Use |
|---|---|
| `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY` | Provider keys (never written to files or logs); `OLLAMA_HOST` for a local Ollama |
| `DEEPSEEK_API_KEY`, `DASHSCOPE_API_KEY`, `MOONSHOT_API_KEY`, `ZAI_API_KEY` | DeepSeek, Qwen (Model Studio), Kimi, GLM; `<NAME>_BASE_URL` / `<NAME>_MAX_CONTEXT` override the endpoint / window |
| `AWS_REGION` + `AWS_BEARER_TOKEN_BEDROCK` or AWS keys / `~/.aws/credentials` | Amazon Bedrock (Converse API, SigV4) |
| `GOOGLE_CLOUD_PROJECT`, `GOOGLE_CLOUD_LOCATION` + Application Default Credentials | Vertex AI (Gemini and Claude) |
| `AZURE_OPENAI_ENDPOINT` + `AZURE_OPENAI_API_KEY` or Entra ID (`AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET`) | Azure OpenAI v1 API |
| `OPENAI_BASE_URL` | OpenAI-compatible endpoints |
| `THREADS3_PROVIDER`, `THREADS3_MODEL` | Defaults when the spec is `""` |

To test agents offline without a network or API keys, use `integrations/model/fake` (`fake.Script`, `fake.Call`, `fake.Reply`) together with `agentkit/agenttest` (`agenttest.AssertToolCalled`, `agenttest.AssertText`, `agenttest.AssertInterrupted`, `agenttest.CountTool`):

```go
m := fake.Script(
	fake.Call("weather", map[string]any{"city": "Oslo"}),
	fake.Reply("It is sunny in Oslo."),
)
res, _ := a.Chat(ctx, "", "Weather in Oslo?")
agenttest.AssertToolCalled(t, res, "weather", map[string]any{"city": "Oslo"})
agenttest.AssertText(t, res, "Oslo")
```

Keys, endpoints and the HTTP client can also come from your code — per tenant, from a secrets manager, through a proxy or an instrumented transport — with `provider.OpenWith("openai:gpt-5", provider.Options{APIKey: key, BaseURL: url, HTTPClient: client})`.

## Extending threads3

Every extension point is an interface with a contract suite you can run in your own tests (worked examples: [`cookbook/04-custom-model`](cookbook/04-custom-model), [`cookbook/05-custom-backend`](cookbook/05-custom-backend)):

| Extend | Interface | Contract suite |
|---|---|---|
| A model provider | `model.Model` — or `model.FromFunc(info, caps, fn)` for any request → message function, `model.NewStream` for streaming ones | `model/modeltest` (`modeltest.Stream(t, m, req)`) |
| Where file tools keep files | `backend.Backend` (+ optional `Executor`, `Grepper`) | `backend/backendtest` (`backendtest.Run`) |
| Checkpoints | `checkpoint.Saver` | `kernel/checkpoint/checkpointtest` |
| Long-term memory store | `kvstore.Store` | `kernel/kvstore/kvstoretest` |
| Engine storage | `store.Store` | `store/storetest` |
| Middleware | `agentkit.Middleware` | `agentkit/mwtest` (same behavior on recovery and resume) |
| Providers by name | `provider.RegisterWith("name", factory)` | — |

## In production

- **Concurrency.** `kernel.Runnable`, `agentkit.Agent` and `deep.Agent` are safe for concurrent use: build one per configuration and share it. Invocations of different threads run in parallel; one thread runs one invocation at a time, across processes too with a shared PostgreSQL/MySQL store (`WithMultitask` picks wait or reject).
- **Errors.** Failures carry a `schema.Code`: `errors.Is(err, schema.CodeRateLimited)`, `schema.CodeOf(err)`, `schema.IsRetryable(err)`.
- **Tracing and metrics.** With the OpenTelemetry SDK in your service, `otelsdk.Middleware(otelsdk.Config{})` (module `github.com/threads3/threads3/integrations/otel/otelsdk`) traces agents through your own TracerProvider — spans nest under the request that invoked the agent — and records the GenAI metrics `gen_ai.client.token.usage` and `gen_ai.client.operation.duration`. Without the SDK, `integrations/otel` exports OTLP itself (`exp.Middleware()`), with `otel.Propagate` / `otel.ContextWithParent` to join the caller's W3C trace and `otel.TraceParent(ctx)` to hand a tool's span to the services it calls. Neither records prompts, replies or tool data.
- **Storage.** Agent threads run in memory by default with zero database driver dependencies; durable threads use the thread log — `deep.WithSessionStore` with `log.NewJSONL(dir)` (zero-dependency files) or `log.NewSQL` bridged off `integrations/store/{sqlite,postgres,mysql}` (`Store.SQLDB`). Workflows persist as kernel checkpoints: `kernel/checkpoint/sqlite` or the store-backed savers.
- **Platforms.** The library builds and runs on Linux, macOS and Windows. The local exec sandbox (Seatbelt on macOS, bubblewrap on Linux) and background processes are Linux/macOS features: elsewhere a sandboxed command or a background process fails with `capability_missing` — it never runs unsandboxed.

## Beyond the library

To expose any `agentkit.Agent` or `deep.Agent` directly over HTTP+SSE without a separate server runtime, mount `agenthttp.New(a)` (`GET /healthz`, `POST /chat` with optional multimodal `parts`, `POST /approve`, `POST /continue`, `GET /threads/{id}`, optional `/inspect/`) with built-in production middleware (`agenthttp.Chain`, `WithBearerAuth`, `WithAuth`, `WithRateLimit`, `WithConcurrencyLimit`, `WithCORS`). To expose your `tool.Tool` slices or agents (`mcpserver.AgentTool`) as a standard MCP Server for Claude Desktop, Cursor, or any MCP client, use `mcpserver.New` (`ServeStdio` or Streamable HTTP `Handler()`).

Runnable core library examples live in [`cookbook/`](cookbook) (`01-deep-agent` through `10-production-agent`). Multi-tenant server runtimes, declarative governance stacks, A2A/ACP servers, and CLIs are built on top of this library as separate companion modules (`github.com/threads3/runtime`).

## Stability

| Package | Status |
|---|---|
| `kernel`, `kernel/checkpoint/...` | Beta: API settling, semantics covered by contract tests |
| `agentkit`, `deep` | Beta: may gain options; breaking changes are noted in release notes |
| `kernel/inspect`, `agentkit/evals`, `agentkit/multi`, `mcp/mcpserver`, `rag`, `integrations/embedding/...`, `deep/interpreter` | New: API may still change |
| `durable`, `durable/durabletest` | New: deterministic replay execution on `log`; API may still change |
| `flow` | New: typed state graphs compiled onto `durable`; API may still change |
| `log`, `log/logtest` | Append-only thread log (`WithSessionLog` records into it, `WithSessionStore` runs threads on it); format versioned |
| `tool`, `model`, `schema`, `integrations/model/...` | Stable core types |
| `store`, `integrations/store/...` | Shared persistence contract and SQLite/PostgreSQL/MySQL adapters |

Run `go test ./...` from this directory; storage backends also have `scripts/pgtest.sh` and `scripts/mysqltest.sh`. See [CONTRIBUTING.md](CONTRIBUTING.md) for the checks every change passes, [SECURITY.md](SECURITY.md) for security reporting and invariants, and [CHANGELOG.md](CHANGELOG.md) for release notes.

## License

[Apache License 2.0](LICENSE).
