# threads3 reference

The engine, the server and the CLI: model adapters, tools, policy, durable stores (SQLite / PostgreSQL / MySQL), run orchestration, sub-agents, skills, background processes, the local entry point and the CLI. The library layers (`deep`, `agentkit`, `kernel`) are introduced in the [README](../README.md); this page covers what sits around them. A Chinese version is [reference.zh-CN.md](reference.zh-CN.md).

## The three layers at a glance

| Layer | Package | Counterpart | In one sentence |
|---|---|---|---|
| L3 | `deep` | `create_deep_agent` | One call gives an agent with planning, files, sub-agents, summarization, skills, memory and approvals; threads are kept in SQLite by default |
| L2 | `agentkit` | `create_agent` | A model node plus one durable task per tool call; middleware hooks (before / after / wrap) compile to graph nodes |
| L1 | `kernel` | `StateGraph` / Pregel | State channels with reducers, Command / Send, checkpoints, Interrupt / Resume, time travel |

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5", // or "openai:gpt-5", "openrouter:…"; keys come from the environment
	deep.WithTools(search),
	deep.WithSubAgents(deep.SubAgent{Name: "critic", Description: "Reviews drafts"}),
	deep.WithInterruptOn("send_email"))
if err != nil {
	return err
}
defer a.Close()

for ev, err := range a.Stream(ctx, "thread-1", agentkit.Prompt("Write a research report")) { // range-over-func streaming
	if err != nil {
		return err
	}
	if ev.Kind == agentkit.EventText {
		fmt.Print(ev.Text)
	}
}
res, err := a.Invoke(ctx, "thread-2", agentkit.Prompt("Send the report to the team"))
if err == nil && res.Interrupted() { // waiting for approval: approve all (sub-agents' requests included), or agentkit.Decide per call
	res, err = a.Invoke(ctx, "thread-2", agentkit.ApproveAll(res))
}
report, err := agentkit.Output[Report](res) // the structured answer of deep.WithOutput[Report]()
```

- **Concurrency.** Tasks of one step (several tool calls of one model reply, several `task` sub-agents) run in parallel, bounded by `agentkit.WithMaxParallelTools(n)` / `kernel.WithMaxConcurrency(n)`; the first failure cancels its siblings. `a.Batch(ctx, inputs, n)` runs several inputs concurrently with results in input order. `Stream` is a goroutine pipeline with a buffered channel; the token streams of parallel sub-agents join the parent's stream tagged with `ev.Path`.
- **Declarative workflows** (the `graph.Graph` JSON the platform's canvas produces) compile onto the kernel: `kernelgraph.Compile(g, kernelgraph.Options{Funcs, Graphs, Exec})`, with conditional edges, loop bounds, retry / timeout / on_error, parallel / subgraph / map (nested threads, crash-safe) and interrupts. Write graphs in code with `kernel` (agentkit and deep are built on it); use `graph` when the workflow is data that is stored, validated and versioned. `graph`'s retry / timeout / cache are workflow policies with engine semantics (per-attempt events and call ids, non-retryable error codes, a cache key over the node's configuration and the state it reads); they share only the cache store with the kernel: `kernelgraph.CacheOf(kernel.NewMemoryCache(n))` (or any `kernel.Cache`).
- **State can be a plain struct:** `kernel.NewStateGraph[S]()`, fields named by `json` tags, merged as declared by `reduce:"append|sum|merge"`.
- **Middleware takes part in the hooks whose interfaces it implements:** `BeforeModel(ctx, *Context)`, `WrapToolCall(ctx, call, next)`, `Tools()`, `SystemPrompt(state)`, `Channels()`; one-off ones with `agentkit.BeforeModel("name", fn)` and the other func forms. A middleware named like one of `deep`'s built-ins replaces it.
- **Thread storage:** a SQLite file by default; `deep.WithCheckpointer(storesaver.New(store, scope))` (or `deep.WithStore(store, scope)`) keeps threads in the framework store (SQLite / PostgreSQL / MySQL), where a node's `kernel.OnCommit[store.Tx]` hook commits domain writes in the same transaction as the task's outcome.
- **File backends:** `deep.StateBackend()` (default, checkpointed with the thread), `deep.FilesystemBackend(dir)` (`os.Root`: paths cannot leave the directory), `deep.LocalShellBackend(dir, spec)` (plus a sandboxed `execute` tool), `deep.StoreBackend(store, namespace)` (outlives the thread), `deep.SandboxBackend(cfg)` (remote sandboxes) and `deep.CompositeBackend(def, map[prefix]Backend)`.
- **Examples:** `cookbook/00-deep-agent` (start here), `cookbook/29-kernel-graph` (struct state + Send + human review).

## Structured output

`Definition.Output` enforces a JSON-schema final answer: the engine offers a synthetic `final_answer` tool; a schema-valid call ends the run with `record.output` (canonical JSON), invalid input sends the validation error back for a retry, a text-only turn is nudged once and then fails with `output_invalid`, and the budget wrap-up is restricted to that tool. `RunRecord.Output` is stored by every backend; `run.finished` events and the API carry it (`engine/structured_test.go`).

## Model fallback and OpenTelemetry

`agent.Definition.FallbackModels` (≤3, ordered): once the retry policy is exhausted on a retryable / unavailable error — and only before any content streamed — the engine moves to the next candidate (capability-gated: vision, tools, context window; skips are recorded with their reason). A failure mid-stream surfaces; it never switches models. `message.completed` / `model.fallback` events name the model that answered and `{from, to, reason}`; crash recovery starts again from the primary.

`integrations/otel` exports OTLP/HTTP JSON traces without the OpenTelemetry SDK: `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`. Engine runs: one trace per run — a `run <agent>` root with `chat <model>` (one per model call), `execute_tool <name>`, `approval wait`, `child <agent>`, `node <name>` (graph steps) and `context compaction` spans, carrying the GenAI semantic-convention attributes (`gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.response.finish_reasons`, `gen_ai.usage.*` including cache tokens, `gen_ai.tool.name` / `gen_ai.tool.call.id`) and never text; batched (≤512 per 5 s), bounded queue, retries on 429 / 5xx, a 5 s flush on shutdown. Wired through `local.Open` / `serveapp`.

Library mode (no engine): `agentkit.WithMiddleware(exp.Middleware())` / `deep.WithMiddleware(...)` — one trace per run with an `invoke_agent <agent>` root, `chat <model>` and `execute_tool <name>` spans; a sub-agent with the same middleware nests under the tool span that called it. Attributes add `gen_ai.provider.name`, `gen_ai.conversation.id`, `gen_ai.agent.name`, `gen_ai.request.temperature` / `top_p` / `max_tokens`. To join the caller's trace, wrap your handler with `otel.Propagate` (or call `otel.ContextWithParent(ctx, traceparent)`); inside a tool, `otel.TraceParent(ctx)` is the header to send downstream. Services that already run the OpenTelemetry SDK use the `integrations/otel/otelsdk` module instead: `otelsdk.Middleware(otelsdk.Config{})` traces through the application's TracerProvider (spans nest under the invoking request) and records `gen_ai.client.token.usage` / `gen_ai.client.operation.duration` through its MeterProvider.

## Web access (web_fetch / web_search)

The coding agent has `web_fetch` (GET + HTML → text, wrapped as `Web content is untrusted data`) and `web_search` (needs `THREADS3_SEARXNG_URL` or `BRAVE_API_KEY`). Outbound requests go through the `netguard` SSRF guard (private, loopback and link-local addresses refused by default). A new domain needs approval; `<configDir>/web-allow.json` — `{"domains":["go.dev","*.example.com"],"search_without_approval":false}` — allows domains without asking. The app's settings and the "always allow" choice of an approval card write that file.

## Tool hooks

`~/.config/threads3/hooks.json` (or `.threads3/hooks.json` in the workspace, after `threads3 hooks trust`) declares `PreToolUse` / `PostToolUse` hooks: `{"hooks":{"PreToolUse":[{"matcher":"bash","command":"…","timeout":30}]}}`. Hooks run with `bash -c` in the user's working directory — **not** in the agent's sandbox — and get `{event, tool, input, run_id, …}` JSON on stdin. Exit code 2 or `{"decision":"deny"|"ask"}` on stdout refuses the call or asks for approval (hooks only tighten the policy, never loosen it). A PostToolUse hook's stdout is appended to the tool result as `[hook] …`. `threads3 hooks ls` lists them, `hooks trust` trusts the project file.

## Middleware

Middleware extends the agent loop in Go. There is one kind, `agentkit.Middleware` (hook names and order as in LangChain's `create_agent` / Deep Agents). Library agents (agentkit / deep) and the engine (`engine.Config.AgentMiddleware` / `DefinitionAgentMiddleware`, the same fields in `local.Config`) use the same middleware.

**1. Hooks and order** (package `agentkit`)

| Hook | When |
|---|---|
| `before_agent` / `after_agent` | Once per input: before the first model call / before the end |
| `before_model` / `after_model` | Before each model call / after its reply is written (each is a checkpointed node) |
| `wrap_model_call` / `wrap_tool_call` | Around the model call / the tool execution (edit the request or the reply, intercept or rewrite a tool call) |

`before_*` hooks run first to last, `after_*` last to first, `wrap_*` nest (the first is outermost). A middleware can also bring tools (`ToolProvider`), system prompt sections (`PromptProvider`) and state channels of its own (`ChannelProvider`).

**2. Writing one**

```go
// a function (≈ LangChain's @before_model)
logger := agentkit.BeforeModel("log", func(ctx context.Context, c *agentkit.Context) error {
	slog.Info("model call", "messages", len(c.Messages()))
	return nil
})
// a capability unit (≈ Deep Agents): a struct implementing Name() + Tools() + SystemPrompt() + WrapToolCall();
// definitions need not list its tools (see cookbook/15-middleware)
cli, err := local.Open(ctx, local.Config{Workspace: ws, Model: m, AgentMiddleware: []agentkit.Middleware{logger, ticket}})
```

Ready-made middleware lives in `agentkit/prebuilt` (`ToolCallLimit`, `ToolRetry`, `ContextEditing`, `LLMToolSelector`, `ModelCallLimit`, `Rubric`, `ReplyRedact`, `PII`, …); `agentkit.NewStack(...).Replace/InsertAfter/Remove(...).Build()` edits a stack by name.

**The default stack** (the order `govern.Config.Build` produces with everything enabled; `before_*` top-down, `after_*` bottom-up, upper `wrap_*` outside)

<!-- builtin-stack:start -->
| Phase | Middleware | Hooks | Fail mode | Permissions needed |
|---|---|---|---|---|
| — | `skills` (capability) | system_prompt, wrap_model_call | closed | — |
| — | `memory` (capability) | seed (the task's first message) | — | — |
| 10 | `keyword_reply` | before_agent | open | finish_run |
| 20 | `model_limit` | before_model | closed | finish_run |
| 30 | `compact_tool` | — (tool + prompt) | open | history_edit |
| 40 | `tool_selector` | wrap_model_call | open | — |
| 40 | `truncate_args` | wrap_model_call | open | — |
| 40 | `clear_tool_results` | wrap_model_call | open | — |
| 40 | `unsupported_content` | wrap_model_call | open | — |
| 40 | `tool_search` | wrap_model_call | open | — |
| 50 | `tool_limit` | wrap_tool_call | open | — |
| 50 | `tool_retry` | wrap_tool_call | open | — |
| 60 | `rubric` | wrap_model_call | open | reject_reply |
| 60 | `reply_check` | wrap_model_call | open | reject_reply |
| 60 | `reply_redact` | wrap_model_call | closed | edit_reply |
| 60 | `pii` | wrap_model_call | closed | edit_reply, finish_run |
| 70 | `run_notify` | after_agent | open | network |
<!-- builtin-stack:end -->

- `govern.Config.Build` builds every entry as agentkit middleware for the engine's `Config.AgentMiddleware` / `DefinitionAgentMiddleware`. The capabilities (`skills` / `memory`) come first when a definition lists the `skill` / `memory_*` tools; a middleware of the same name replaces one, and a definition without those tools gets neither.
- The order that results: budgets (`model_limit`) before any request shaping; `tool_limit` outside `tool_retry`, so a refused call is not retried; replies are shaped `reply_redact` → `reply_check` → `rubric`, so checks and grading see the redacted reply.
- Custom middleware without a placement goes last (phase 0): the latest `before_*`, the earliest `after_*`, the innermost `wrap_*`; move it with `agentkit.WithPlacement` / `Placement()` or `agentkit.Stack`'s `InsertAfter` / `InsertBefore` / `Replace` / `Remove`. Fail mode: a failing agentkit middleware fails the call by default (closed); `agentkit.WithFailMode(mw, agentkit.FailOpen)` notes the failure and skips the middleware instead. `govern/stack_doc_test.go` pins this table to what the built-ins declare.

**3. Control flow and the durability contract**

- `c.JumpTo(agentkit.JumpEnd|JumpModel|JumpTools)` ends the run / goes back to the model / goes to the tools; a `wrap_model_call` may answer without calling `next`, or append feedback to the request and call again (the rejected reply is not stored); setting `ModelRequest.Model` to a model resolved by `Runtime.Models(name)` routes the call (on the engine the definition's fallback chain stays).
- State: declare `kernel.NewReducedChannel(...)`, offer it through `Channels()`, write it with `c.Write(ch.Set(v))` in hooks and `agentkit.ToolWrites` in tools; writes commit with the step, exactly once. On the engine these channels carry over to the task's next run.
- **Rules:** the same state must give the same result (crash recovery replays hooks); never edit a request or a tool input in place. `agentkit/mwtest.Check(t, mw)` checks both. `agentkit.EmitNote` records a decision (the engine stores it as `middleware.applied`), `agentkit.DenyTool` marks a call as refused.
- Self-check: a hook method with the wrong signature silently does nothing. `agentkit.LintChain(mws)` lists middleware taking part in no hook and duplicate names; the engine reports these warnings in every run's `middleware.chain` event.

**4. Advanced**

- Fail modes: `agentkit.WithFailMode(mw, agentkit.FailOpen)` notes and skips on errors; the default (closed) fails the call, and a failing tool guard withholds the tool. Panics count as errors.
- Placement: `agentkit.WithPlacement(mw, agentkit.Placement{Phase, After, Before})` or a `Placement()` method; `agentkit.Stack` orders them and reports contradictions.
- Permissions: `agentkit.Restrict(perms, mw)` bounds what middleware from an untrusted source may do (end the run, edit replies, route models, rewrite history, …); effects beyond its permissions are undone and noted.

**5. Governance** (package `govern`, for hosts)

Declarative configuration for non-developers: `govern.Parse` / `Config.Build` parse and build the JSON configuration, `Catalog` describes the built-ins for UIs, `RegisterTyped` registers custom factories, `PermsProject` / `PermsTenant` are trust presets, `govern/remote` is the external middleware protocol. `Config.Build` produces agentkit middleware (built-ins, registered customs and external middleware alike); `BuildChain` is the engine's. Package `middleware` keeps only the built-ins' configuration types. The platform and the general agent use it; code assembling its chain in Go does not need it, and `engine` does not depend on it. Example: `cookbook/15-middleware`.

## Using the engine as a library

```go
// a typed tool: the input schema and the decoding come from the struct
type SearchIn struct {
	Query string `json:"query" desc:"Search terms"`
	Limit int    `json:"limit,omitempty" desc:"Maximum results"`
}
search := tool.Typed(tool.Spec{Name: "search", Version: "1", Description: "Search the docs",
	Effect: tool.EffectReadOnly}, func(ctx context.Context, c tool.Call, in SearchIn) (tool.Result, error) {
	return tool.TextResult(hit(in.Query, in.Limit), false), nil
})

ws, _ := os.MkdirTemp("", "demo-")
cli, err := local.Open(ctx, local.Config{Workspace: ws, Model: m, Tools: []tool.Tool{search}})
if err != nil {
	return err
}
defer cli.Close()

v, err := cli.Run(ctx, agent.Definition{
	Name: "demo", Instructions: "…", Tools: []string{"search"},
	Policy: policy.Config{Mode: policy.ModeAutoEdit},
}, "Search for threads3")
if err != nil {
	return err
}
fmt.Println(v.Record.Result)
```

Concept map: `local.Client` wraps it all → `engine.Engine` schedules runs (a task is a conversation, a run one execution); `tool.Tool` + `Effect` declare side effects; `policy` decides allow / ask / deny; `store` persists everything (SQLite / PostgreSQL / MySQL); `sandbox` confines exec tools; `graph` orchestrates multi-node workflows.

## Quick start (CLI)

```sh
go build -o threads3 ./cmd/threads3

export ANTHROPIC_API_KEY=...   # or OPENAI_API_KEY
./threads3 "Walk me through this repository"   # one prompt
./threads3                                      # REPL: one run per line, on one task
./threads3 serve                                # HTTP+SSE server (default 127.0.0.1:7433)
./threads3 --remote http://127.0.0.1:7433 "prompt"   # use a remote server
./threads3 version
```

## Environment variables and flags

| Setting | Meaning |
|---|---|
| `ANTHROPIC_API_KEY` / `OPENAI_API_KEY` / `GEMINI_API_KEY` (or `GOOGLE_API_KEY`) / `OPENROUTER_API_KEY` | Provider choice: without a flag, the first key found (Anthropic → OpenAI → Gemini) |
| `THREADS3_PROVIDER` / `--provider` | Force a provider (`anthropic` / `openai` / `gemini` / `openrouter` / `ollama`, the vendor presets `deepseek` / `qwen` / `kimi` / `glm`, the cloud providers `bedrock` / `vertex` / `azure`); other names use the OpenAI-compatible protocol; `ollama` uses the local `OLLAMA_HOST` (default http://localhost:11434, no key) |
| `THREADS3_MODEL` / `-m` | Model name (defaults `claude-sonnet-4-5` / `gpt-5`) |
| `OPENAI_BASE_URL` / `--base-url` | An OpenAI-compatible endpoint |
| `THREADS3_OPENAI_API` / `--openai-api` | `responses` (default for the official OpenAI endpoint) / `chat` (default for a custom base URL) |
| `-w` | Workspace (default: the current directory) |
| `--mode` | `suggest` (reads run, everything else asks) / `auto-edit` (reads and writes run, exec asks) / `full-auto` / `plan` |
| `--sandbox` | `none` (trusted local machine) / `read-only` / `workspace-write` (default; the start line shows the backend in use) |

## Subcommands

- `threads3 serve [--addr 127.0.0.1:7433] [--allow-remote] [--cors-origin X] [--token-file F] [--sandbox mode] [--store sqlite|postgres|mysql] [--dsn-env VAR] [-mode m] [-w dir]` — the HTTP+SSE server; the token is generated on first start (mode 0600, default `<workspace>/.threads3/server.token`); listening beyond loopback needs `--allow-remote`
- `threads3 --remote URL [--token-file F]` — run / repl / resume / runs against a remote server
- `threads3 runs ls` / `threads3 runs show <id>` — past runs
- `threads3 resume <id>` — re-attach to a running run (approvals included)
- `threads3 memory ls [--kind project|user]` / `threads3 memory rm <id>` — long-term memories
- `threads3 mcp ls` — the servers of mcp.json with their protocol era (modern / legacy), tool count and status
- `threads3 mcp trust` — trust this workspace's `<ws>/.threads3/mcp.json` (its digest goes to `<configDir>/trusted-mcp.json`)
- `threads3 hooks ls|trust`, `threads3 inspect threads|state|history|serve`, `threads3 research`, `threads3 device` / `devices`, `threads3 triggers`, `threads3 acp`, `threads3 new`
- Ctrl-C once cancels the current run, twice exits

## Cookbook

| Directory | Shows |
|---|---|
| `00-deep-agent` | A deep agent with streaming, files and todos |
| `01-minimal-agent` | The smallest run: Start + WaitTerminal |
| `02-streaming` | `Client.Watch` live events |
| `03-typed-tool` | `tool.Typed`: input struct → schema + decoding |
| `04-custom-tool` | A custom tool with `tool.Func` |
| `05-sub-agents` | Delegation with the `task` tool + the run tree |
| `06-mcp-tools` | An in-process MCP server + the `mcptool` adapter |
| `07-durable-resume` | The engine closes mid-run and the run completes after reopening the same store |
| `08-approval` | Approval mode (suggest) for a write tool |
| `10-embed-server` | An in-process `server` + the `client` SDK |
| `12-memory` | The `memory_write` / `memory_search` tools |
| `13-skills` | `.threads3/skills` SKILL.md loaded on demand |
| `15-middleware` | Capability-unit middleware (tools + prompt + hooks) + `govern` configuration and custom registration |
| `26-hybrid-workflow` | A hybrid graph workflow (compute → agent → model + conditional loop) |
| `27-graph-loop` | Parallel graph branches + a human interrupt |
| `28-graph-map` | A graph `map` node: concurrent subgraphs, ordered results |
| `29-kernel-graph` | A kernel state graph: struct state, Send, human review |
| `30-inspector` | The kernel debugger UI |
| `31-serve-code-agent` | A Go-built deep agent served by the engine |
| `32-custom-model` | A custom model provider (`model.FromFunc` router) + the `modeltest` contract |
| `33-custom-backend` | A custom file backend for the file tools + the `backendtest` contract |

Run any with `go run ./cookbook/NN-*` (fake model by default; `-live` with an API key uses a real model). Shared plumbing: `cookbook/internal/demo` (`demo.Model(live, steps…)`, `demo.Text`, `demo.Call`).

## Sandbox

- bash runs sandboxed by default: `sandbox-exec` (Seatbelt) on macOS, `bwrap` on Linux (CI runs it for real); unavailable elsewhere.
- `workspace-write`: writes to the workspace, `$TMPDIR`, `/private/tmp`, /dev devices and the writable roots the CLI adds (the directories of `GOCACHE` and `GOMODCACHE`, `os.UserCacheDir()`); the state directory (`.threads3`) stays unwritable even inside the workspace; no network by default.
- `read-only`: writes only to scratch (tmp, /dev).
- `--sandbox none`: trusted local execution (no sandbox).
- Without network, external hosts are unreachable but the local network works, so development servers and their tests can start in the sandbox and be reached on localhost. Known limit: Seatbelt's `localhost` rule covers every local interface address, so a server bound to `0.0.0.0` is reachable from the LAN; the system prompt asks for `127.0.0.1`.
- When a sandbox is requested but its backend is unavailable, bash returns `capability_missing: sandbox unavailable` — it **never** falls back to unsandboxed execution.
- Policy: in `auto-edit` mode, sandboxed exec calls run without asking; unsandboxed ones still ask.

## Large results and read_blob

- A tool result whose text block exceeds 16 KiB is written whole to `<stateDir>/blobs` (content-addressed `blob:sha256:<hex>`, atomic writes); the conversation keeps the first and last 6 KiB with an elision marker.
- With a blob store configured, the runtime registers `read_blob` (read-only; `ref`, `offset_bytes`, `limit_bytes` ≤16 KiB) and adds it to every definition's tools; refs are checked against (scope, run, task) — another scope or task is refused, a continued run of the same task may read them.

## PostgreSQL

The local CLI uses SQLite; a server can keep its state in PostgreSQL, coordinated across processes:

```sh
export THREADS3_DATABASE_URL="postgres://user@host/db"   # the DSN is read only from the environment and never logged
./threads3 serve --store postgres --dsn-env THREADS3_DATABASE_URL
```

- `--dsn-env` names the variable holding the DSN (default `THREADS3_DATABASE_URL`); blobs stay in the local `<stateDir>/blobs`.
- One coordinator per workspace through `pg_try_advisory_lock(hashtext("threads3:"+workspace))`; when the lock is lost (connection gone) the engine shuts down gracefully. In multi-instance mode several engines share one database instead.
- `Transact` runs at READ COMMITTED and retries serialization failures / deadlocks (40001 / 40P01) up to 3 times before reporting `transaction_conflict`, so callbacks must be safe to retry.
- The schema (version 2, the same on every backend) is created on first open; a database with a newer schema version refuses to start, and a version-2 database refuses older binaries.
- Tests: `./scripts/pgtest.sh` starts a throwaway PostgreSQL 17 cluster (Unix socket, nothing left running) and runs the `integrations/store/postgres` contract tests plus the whole engine suite (with `THREADS3_PG_DSN` set, `testStore` switches the engine tests to PostgreSQL).

## OpenAI Responses API

- The OpenAI adapter speaks two wire protocols: `--openai-api responses` (streaming POST `/responses`) or `chat` (Chat Completions).
- Default: `responses` for the official `api.openai.com` endpoint; `chat` when `--base-url` / `OPENAI_BASE_URL` points at a compatible service. `THREADS3_OPENAI_API` or the flag override it.
- Responses mode sends `store:false` and `include:["reasoning.encrypted_content"]`; reasoning items are kept verbatim in the thinking block's `ProviderMeta["openai.reasoning"]` and sent back unchanged in the next turn.

## Project instructions

- `local.Open` loads `~/.config/threads3/AGENTS.md` (user-wide) and the `AGENTS.md` of every directory from the git root down to the workspace (outermost first); 32 KiB per file and 64 KiB in total, longer ones are truncated with a note. `local.Config.NoInstructions` turns this off.
- Instructions are injected only into the **first run of a new task**, as `<project_instructions path="..." sha256="...">` text blocks at the start of the first user message — stored with it, so continued runs and compaction carry them verbatim; the `run.created` event lists `{path, sha256}`.
- Trust boundary: instructions shape the model's behavior but cannot loosen the policy, the sandbox or the tool set (the system prompt says so).

## Skills

- `local.Open` scans `<workspace>/.threads3/skills` and `~/.config/threads3/skills` for a `SKILL.md` in each subdirectory (frontmatter `name:` / `description:`; on duplicate names the first directory wins).
- Progressive disclosure: when a definition includes the `skill` tool, the system prompt ends with a `## Skills` list; the model fetches a skill's body, sha256 and file list (≤200 entries) with `skill {name}`, or a file of the skill's directory with `skill {name, resource}` (symlink escapes refused, 64 KiB cap). Each load emits a `skill.loaded` event.
- Skill text grants no permissions; scripts in a skill run through bash under the usual policy and sandbox.

## Sub-agents

- A definition with the `task` tool gets deep's sub-agent capability from the engine (`deep.Assemble`): the model calls `task {description, subagent_type, fork?, response_schema?}` to start a child run — `description` is the whole task (the sub-agent sees nothing else, unless `fork` also hands it the parent's conversation); the child is a durable run of its own (`parent_run_id` / `parent_call_id` record the lineage), and the parent's call waits for its end and returns its final text (with `response_schema`: the validated JSON).
- `subagent_type` is `general-purpose` (derived from the parent's definition: without `task`, with the general sub-agent prompt; with a `SubAgents` allowlist it must be listed) or a name from the allowlist (a bare name is a registered collaborator from `engine.Config.SubAgents` / `SubAgentSource` with its own tools; one with a description / prompt / model is declared inline). Collaborators marked `Background` can also run in the background through `start_async_task` (`check_async_task` / `update_async_task` / `cancel_async_task` / `list_async_tasks`; the parent's turn waits for them at its end and their results come back as a notification). **Permissions only tighten:** the stricter policy mode and sandbox of parent and child apply, network needs both to allow it, the budget is inherited; `MaxSubagentDepth` defaults to 1.
- At most 4 `task` calls of one batch run at once (read-only batching); a child's token usage counts toward its parent. Children still running when the parent ends (success, failure or cancellation) are cancelled; after a crash, re-dispatching `task` finds the same child (request key `task:<callID>`), never a second one.
- The CLI and HTTP clients watch children after `child.started`, prefixed `[sub:<description>]`, showing only their tool call summaries and final status. `RunView.Children` lists them; HTTP clients cannot forge parent fields (the server builds the SubmitRequest).

## Background processes

- `bash` with `run_in_background: true` starts the command in its own process group and returns `proc_<id>` at once; its output is piped by Go into `<stateDir>/procs/<id>.log` (the process never writes the state directory itself).
- `bash_output {process_id, filter?}` (read-only) returns new output from a stored cursor (≤32 KiB per call, with the running / exited / killed / lost status); `kill_process {process_id}` (exec) sends SIGTERM, then SIGKILL after 3 s, to the whole group.
- Every background process holds a lease in the `resources` table (pid, pgid, `ps lstart`, command, cursor); a run's end (success, failure or cancellation) always reaps them (`run.finished` carries `cleanup: {killed, lost}`); `Engine.Close` kills managed processes and records them as `lost`; crash recovery kills a process only after `kill(pid, 0)` and an lstart comparison prove it is the one it started — **it never touches a process it cannot prove is its own**. At most 8 background processes per run.
- darwin and linux only; elsewhere `run_in_background` returns `capability_missing`. Background processes are sandboxed like any command.

## Context compaction

- Before each model call the engine estimates `est + MaxOutputTokens + 5%·W > 85%·W` (W = the model's `Capabilities().MaxContext`: 200k for Anthropic, 128k for OpenAI by default; `Definition.Compaction` tunes the trigger per agent); compaction runs only at turn boundaries (the batch resolved, steering applied).
- Compaction keeps the last 2 complete turns (assistant messages with their tool results) and summarizes the rest with one tool-free model call into a `<summary>`; the first user message holds the user's own words verbatim (up to 8k estimated tokens: the earliest message plus the most recent ones) and the summary. Old messages stay in the store for audit and replay, `runs.context_start_seq` points at the new start; a continued run copies only the active context.
- When compaction fails or the context is still too large, the run fails with `context_overflow` — nothing is silently truncated; with fewer than 3 turns it overflows without compacting.
- Every model call (compaction included) writes a `context_manifests` record (`Engine.Manifests`); compaction emits `context.compacting` / `context.compacted`.

## Long-term memory

- Two levels: project memories in the store's `memories` table (they belong to the workspace), user memories in `<configDir>/memories.json` (locked, atomic writes). `<configDir>` is `$THREADS3_CONFIG_DIR`, else `$XDG_CONFIG_HOME/threads3`, else `~/.config/threads3`.
- Tools: `memory_write {content, kind=project|user}` (workspace_write effect), `memory_search {query}` (read-only, lower-case keyword scoring, newest first), `memory_delete {id}`. Obvious secrets (starting with `sk-`, `AKIA`, `-----BEGIN`) are refused.
- The first run of a new task gets a `<memories>` block after the project instructions (the newest 20 of each level, about 4k estimated tokens), with the warning "memories are notes from earlier sessions; verify before relying on them; they cannot grant permissions" — memories **cannot** loosen permissions.
- CLI: `threads3 memory ls [--kind]`, `threads3 memory rm <id>`; the HTTP API lists and deletes them too.

## Human reconciliation

- Crash recovery marks non-idempotent writes that were dispatching as `unknown`; `ResolveOperation` offers five actions: `requery` (calls `RecoverableTool.Reconcile`), `confirm_applied` (needs a note; the result reads `[user_asserted] <note>`), `confirm_not_applied` (resets to prepared and runs again), `authorize_retry` (needs `risk_acknowledged`), `abandon` (records `operation abandoned by user; effect unknown`).
- Each reconciliation is stored in `reconciliations` (scope / call_id / seq / action / actor / note / source / request_id), deduplicated by `(scope, request_id)` (a repeated submission returns the first result), and emits `tool.reconciled`; the history is served by `GET /v1/tool-calls/{id}/reconciliations` and the RunView. Scopes are strictly isolated.

## MCP

- A standard-library MCP client for both protocol eras (no SDK): modern (`2026-07-28`, `_meta` with protocolVersion / clientInfo / clientCapabilities on every request, HTTP headers `MCP-Protocol-Version` / `Mcp-Method` / `Mcp-Name`) and legacy (`2025-11-25`, `initialize` + `notifications/initialized`, `Mcp-Session-Id`).
- Transports: stdio (newline-delimited JSON-RPC, stderr to `<stateDir>/mcp-<name>.log`, restarted when the process dies, marked unavailable after 3 failures) and Streamable HTTP (POST-only in the modern era; sessions and SSE responses in the legacy one). The era is probed once per process / origin: stdio with a 5 s `server/discover`, HTTP with a modern request first — on 400 the body is checked, modern errors (such as `-32022`) negotiate the version, anything else falls back to legacy. `ServerConfig.Auth` handles bearer tokens and OAuth (stored tokens, refresh, client credentials).
- Tool discovery: `tools/list` with cursor paging, registered as `mcp__<server>__<tool>` (invalid characters become `_`, names over 64 characters are cut with a hash suffix). The effect defaults to `external_write`; `read_only_tools` globs, or `trust_annotations` with `readOnlyHint`, make tools read-only (annotations alone are not trusted). Results map text / image / audio / resource_link / embedded resources / structuredContent / isError; `resultType: input_required` reports "not supported yet".
- Configuration: `<configDir>/mcp.json` (user) + `<workspace>/.threads3/mcp.json` (project, skipped until `threads3 mcp trust` records its sha256); `command` and `url` are exclusive; `${env:NAME}` expands at load time only and never reaches logs or events. `threads3 mcp ls` shows them, `mcp trust` trusts them; the start line prints `mcp: <name> (<era>, N tools)` or a warning.

## OpenRouter

- `--provider openrouter` uses the OpenAI Chat Completions adapter on `https://openrouter.ai/api/v1`, default model `nvidia/nemotron-3-ultra-550b-a55b:free`; the key is `OPENROUTER_API_KEY`, else `OPENAI_API_KEY`. OpenRouter's recommended `HTTP-Referer` / `X-Title: threads3` headers are sent (`openai.Config.Headers` customizes them).
- The chat adapter accepts both `reasoning` (OpenRouter) and `reasoning_content` (DeepSeek) in deltas.
- Live tests: with `OPENROUTER_API_KEY` set, `go test -tags live ./local/ -run Live -v` uses OpenRouter; `THREADS3_LIVE_MODEL` picks another model. Keys come only from the environment.

## Graph workflows

- `graph/` defines durable workflows with these node kinds: `compute` (a registered deterministic function), `model` (one tool-free call, retried once when the schema check fails), `agent` (a child run), `tool` (with the usual approval / sandbox / unknown-outcome semantics), `interrupt` (human input), `parallel` (≤4 concurrent branches), `subgraph` (nested in the same run) and `map` (a subgraph per array element).
- Edges are evaluated in order, the first match wins (`Cond`: `eq|ne|exists|truthy|falsy|contains|not_contains|starts_with|ends_with|gt|gte|lt|lte|empty|not_empty`, dotted paths into nested fields); `MaxVisits` bounds loops and fails with `budget_exhausted` beyond it. `{{key}}` / `{{a.b}}` templates render prompts and tool input; `Validate` reports undeclared keys.
- State keys merge by reducer: `last` (default) / `append` / `merge` / `sum`; parallel branches writing the same key must declare a reducer other than `last`.
- Graphs share the runtime with autonomous agents: the same events (`graph.node_started` / `graph.node_completed` / `graph.interrupted`), approvals (graph tool calls go through the same `dispatchCall` pipeline, recorded with negative turns), budgets, cancellation (propagated to agent nodes' child runs) and crash recovery (compute / model run again, agent nodes re-attach by idempotent request id, tool nodes go through unknown-outcome reconciliation, interrupts keep waiting).
- Persistence: `graph_checkpoints` (CAS version) + `graph_steps` (unique per `branch/node#iteration`, with input / output / child_run_id / call_id); `RunView.Graph` exposes state, frontier and steps.
- Human input resumes an interrupt through `Engine.ProvideInput(ctx, runID, node, value)`, HTTP `POST /v1/runs/{id}/graph-input` or the CLI prompt.
- Usage: `agent.Definition.Graph = "<name>"`, registered with `engine.Config{Graphs, Funcs}`; `engine.New` validates every graph at start. Examples: `cookbook/26`, `27`, `28`.

## Known limits

- The HTTP server authenticates with bearer tokens and has no TLS: put a TLS-terminating reverse proxy in front of it for remote use.
- After a crash, writes that were in flight are marked `unknown` and need a human `ResolveOperation`.

## Research

- `threads3 research --corpus ./docs "question"` (local material); `--searxng URL` adds web search (and enables fetching); `--allow-fetch` allows fetching http(s) sources.
- The research notebook lives in `<workspace>/research/`: `notebook.json` (sources S#, verbatim evidence E#, claims C#), `sources/` (originals with sha256), `report.md` (the report; source / evidence / claim indexes are appended on write). Asking again reuses what is there (incremental research).
- Evidence must be a verbatim quote of a source (whitespace may differ) or it is refused; claims are supported, contested (evidence from at least two sources) or unverified (which the report must say).
- `research_check` verifies that every citation exists, every claim is cited, contested claims explain the conflict in their paragraph, and source files are unchanged.
- Known limit: the check proves that citations match the sources, not that a sentence is fully supported by its quote (a number in the report may not appear in the cited evidence); semantic support needs spot checks.
- Evaluation: `go run ./evals/research/cmd/researchrun --provider openrouter` (fictional-entity corpora, so models cannot answer from memory).

## Remote execution

Let the agent act on another machine: the server coordinates and approves, the device executes.

```sh
threads3 serve -a auto-edit                                      # the server (the device channel is on by default)
threads3 devices --remote URL --token-file user-token add laptop # create a device; prints its token once
threads3 device --server URL --token-file device-token -w ~/code # run the executor on the device (sandbox workspace-write by default)
threads3 --remote URL --token-file user-token --env dev_xxx "task" # run on that device
```

- Devices only connect outward (HTTP long polling), so they work behind NAT.
- The coding tools (read / write / edit_file, list_dir, glob, grep, bash, todo_write) run in the device's own workspace and sandbox; approvals and policy stay on the server.
- A tool call runs on the device exactly once: the operation id is the call id, the device journals before executing, a redelivery returns the cached result, and a device restarting mid-call reports "outcome unknown" instead of running it again.
- An offline device answers `device_unavailable`; a cancelled or timed-out call is cancelled on the device and its process killed.
- Device tokens are stored hashed and `devices rm` revokes them at once; device tokens cannot call the user API, and user tokens cannot act as devices.
- Limit: no background processes (`run_in_background`) on remote devices.
- Remote sandboxes (E2B, Docker / Podman, Daytona, Runloop, Modal) are routed the same way: `integrations/sandbox`.

## A2A, triggers, MySQL

- **A2A 1.0:** `threads3 serve --a2a [--public-url https://host]` serves the coding agent over A2A JSON-RPC at `/a2a/v1` (bearer token and the `A2A-Version: 1.0` header required), with the Agent Card at `/.well-known/agent-card.json`. SendMessage (blocking by default), SendStreamingMessage, GetTask, ListTasks (cursor paging), CancelTask, SubscribeToTask, push notifications and file parts (images, PDFs, text) are supported. Calls needing approval show as `TASK_STATE_INPUT_REQUIRED`; only the owner may approve.
- **Triggers:**
  ```sh
  threads3 triggers --remote URL --token-file F add daily-report --cron "0 9 * * 1-5" --tz Europe/Berlin "Summarize yesterday's commits"
  threads3 triggers --remote URL --token-file F add ci --webhook "Analyze this CI failure"   # prints the hook token once
  curl -X POST URL/v1/hooks/<id> -H "X-Threads3-Hook-Token: …" -H "Idempotency-Key: <delivery>" -d @payload.json
  ```
  A time slot starts once (across restarts too); of the slots missed while down only the latest runs; by default a slot is skipped while the previous run is still going. Webhook payloads reach the agent as untrusted data.
- **MySQL (prototype):** `THREADS3_DATABASE_URL='user:pass@tcp(host:3306)/threads3' threads3 serve --store mysql`. The contract tests and the whole engine suite pass on MySQL 8.4 (`./scripts/mysqltest.sh`); there are no cross-version migrations yet and no load testing.
