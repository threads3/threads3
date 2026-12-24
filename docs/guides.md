# threads3 Developer Guides

Practical guidance for the post-0.5 core:

1. [Choosing the Right Layer (`deep` vs `agent` vs `durable`/`flow`)](#1-choosing-the-right-layer)
2. [Production Persistence, Multi-Replica Locking & Side-Effect Safety](#2-production-persistence-multi-replica-locking--side-effect-safety)
3. [Debugging Prompts, Middleware Order & Tool Calls](#3-debugging-prompts-middleware-order--tool-calls)
4. [Writing Durable Middleware](#4-writing-durable-middleware)
5. [Serving Agents over REST and SSE](#5-serving-agents-over-rest-and-sse)
6. [Model Catalog, Routing and Cross-Provider Threads](#6-model-catalog-routing-and-cross-provider-threads)
7. [Security Guardrails: Taint, Egress, Secrets and Audit](#7-security-guardrails-taint-egress-secrets-and-audit)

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

### Guide an active turn

A service worker can own a thread for an entire turn. Calling `Agent.Steer` from a second writer may have to wait until that turn finishes. If your host already keeps a durable inbox, install `agent.PollSteering` on the worker. It runs before each fresh model request, after tool results. It cannot change a call already in flight.

```go
func guidance(read func(context.Context, string) ([]schema.Message, error)) agent.Middleware {
	return agent.PollSteering("operator", read)
}

// After a commit or restart, check an exact pending message before
// removing it from the host's inbox.
func recorded(ctx context.Context, a *agent.Agent, thread string, m schema.Message) (bool, error) {
	path, err := a.Entries(ctx, thread)
	if err != nil {
		return false, err
	}
	return agent.SteeringRecorded(path, m)
}
```

Add the middleware to `agent.Config.Middleware` or `deep.WithMiddleware`. Only return authorized user text or media for that thread. Use a stable, unique `schema.Message.ID` per instruction and keep the payload immutable. Return a bounded ordered batch without deleting rows. Entries already on the active branch are skipped. Conflicting content for an existing ID stops the attempt before the model call.

Receipts from polling commit with the model step. If a poll, model request or log append fails, retain the pending messages and inspect the thread before recovery. Replaying a committed step skips the reader. If a turn ends without another model request, handle remaining guidance at the next input boundary. Hosts using both paths must use the same ID and content when calling `Agent.Steer`. A recorded instruction alone does not confirm any tool effect.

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

---

## 5. Serving Agents over REST and SSE

Package `x/serve` is the prototype service kernel: a registry of agent factories, a bounded worker queue, and a REST/SSE adapter over the durable agent core.

```go
threads := log.NewJSONL("/var/lib/myagent/threads")
a, err := deep.Open("openai:gpt-5", deep.WithSessionStore(threads))
if err != nil {
	return err
}
reg := serve.NewRegistry()
reg.RegisterInfo(serve.AgentInfo{
	Name:         "assistant",
	Version:      "v1",
	Capabilities: []string{"tools", "stream"},
}, func(context.Context) (serve.Agent, error) { return a, nil })
srv, err := serve.New(serve.Config{Agents: reg, Store: threads, Workers: 4})
if err != nil {
	return err
}
defer srv.Close()
http.ListenAndServe("127.0.0.1:8080", srv.Handler())
```

`ServeACP` exposes one registered agent as an ACP v1 stdio endpoint for editor hosts. ACP sessions are durable server threads, `session/load` replays persisted text history, tool approval pauses are surfaced as `session/request_permission`, and cancellation maps to `stopReason: "cancelled"`. The adapter intentionally rejects client-supplied MCP server configuration and non-text embedded resources in this prototype.

Service surfaces can be selected with composable presets: `serve.PresetProfile("server" | "headless" | "sdk" | "acp" | "minimal")` returns an `ext.Layer`, and `serve.ApplyProfile(&cfg, layers...)` writes the selected `Config.Surfaces` before `serve.New`.

Core endpoints:

| Method | Path | Behavior |
|---|---|---|
| `GET` | `/v1/agents` | Registered catalog metadata (the server does not construct agents just to probe health). |
| `POST` | `/v1/threads` | Create a thread bound to an agent (`{"agent":"assistant","id":"optional"}`). |
| `GET` | `/v1/threads/{id}` | Thread metadata plus projected `ready` / `paused` / `outcome_unknown` / `unknown` state and visible pending approvals. |
| `POST` | `/v1/threads/{id}/runs` | Send `prompt` or `messages`; waits for the run by default, returns immediately with `background=true`, streams SSE with `?stream=true`. |
| `GET` | `/v1/threads/{id}/runs` | List bounded operational run summaries for the thread, including shared SQL rows visible after a worker restart. |
| `GET` / `DELETE` | `/v1/threads/{id}/runs/{run}` | Poll or cancel a queued/background run. |
| `POST` | `/v1/threads/{id}/resume` | Answer approval/input waits (`{"answers":{"<key>":true}}`). The default waits synchronously; `background=true` durably queues the answer write plus continuation and returns a run id. Empty answers in background mode request continuation-only recovery after a previously written answer. `background` and `stream` are mutually exclusive. |
| `POST` | `/v1/threads/{id}/reconcile` | Apply or rerun an outcome-unknown side effect. The default waits synchronously; `background=true` durably queues the verdict write plus continuation and returns a run id. Optional `verdict.write_id` deduplicates client retries of one logical verdict write. |
| `POST` | `/v1/threads/{id}/steer` | Insert steering messages. |
| `POST` | `/v1/threads/{id}/fork` | Fork at a durable execution boundary (or at the leaf when `at` is omitted). |
| `GET` | `/v1/threads/{id}/entries?from=&limit=` | Audit/debug entries. |
| `GET` | `/v1/threads/{id}/entries/stream?from=` | SSE stream of immutable log entries; follows later appends from any worker sharing the store and uses ranged store reads when available. |
| `POST` | `/v1/responses` | OpenAI Responses-compatible subset (`model` is the registered agent name); non-stream runs use the queue, `stream:true` emits Responses SSE. |
| `POST` | `/v1/agui/{agent}` | AG-UI 1.0 HTTP+SSE binding for `RunAgentInput`; the server thread log is authoritative and `runId` is the input idempotency key. |
| `GET` | `/v1/a2a/{agent}/agent-card` | A2A 1.0 agent card prototype endpoint. |
| `POST` | `/v1/a2a/{agent}/rpc` | A2A 1.0 JSON-RPC endpoint (`SendMessage`, streaming SSE, task get/list/cancel). |

Hierarchical thread ids must be escaped as one path segment, for example `tenant%2Fuser%2Fthread`. Invocation SSE `id` values exist only for persistent message events; reconnect with `Last-Event-ID` to replay those messages. Token deltas and result events are transient and intentionally have no cursor id. The separate entries stream uses contiguous immutable entry sequence numbers as event ids: `Last-Event-ID` names the last entry already received, and replay resumes at the next sequence number.


The protocol adapters intentionally expose a compatibility subset. Responses accepts text input, `previous_response_id` thread chaining and streaming semantic events; unsupported OpenAI features are rejected explicitly. AG-UI reconciles the client transcript with the authoritative server thread before submitting the new tail. Neither adapter bypasses approval, quota, tenant namespace checks or durable execution semantics; human approval and outcome reconciliation remain on the native threads3 endpoints. The A2A adapter maps `contextId` to a server thread and `messageId` to the durable input key; it is currently a text-only prototype subset (final-text artifacts, status-level SSE rather than incremental artifact chunks, no push notifications, extended cards or task continuation by `taskId`).

The default memory queue and run-state registry are volatile and bounded (`Config.MaxRuns`); use them for development and single-process prototypes. For multi-process worker crash recovery, inject `serve.NewSQLQueue(db, dialect, scope)` over the same SQL database family as the log store. SQL queue delivery is at-least-once; durable replay preserves exactly-once side effects. Set `Config.DisableWorkers` on a control-plane-only server when execution belongs exclusively to separate worker processes, and inject the shared or host-managed `Config.Queue` those workers can drain; an omitted queue is rejected because the server-created memory queue would be private and every accepted background run would be stranded. Because an omitted `Workers` field is indistinguishable from an intentional zero in Go, `Workers` keeps its historical default of four unless that explicit flag is set. A control-plane-only server still admits durable work and serves thread/run operations, while synchronous streaming invocations remain request-local and never use the embedded runner queue.

For heterogeneous or workspace-bound workers, set `serve.AgentInfo.Placement` when registering the agent and construct each worker's queue with `serve.WithSQLQueuePlacements`. Admission copies the registered key into the durable task, so later registry changes do not rewrite accepted work. When a worker dynamically discovers newly constructible agents, `SQLQueue.SetPlacementFilter` atomically replaces its operational key set without recreating the queue or weakening the filter during the scan. A filtered SQL worker can dequeue rows with a matching key plus rows whose empty key explicitly means unconstrained; foreign rows are skipped in the database query rather than leased and released. The key is stored in an additive side table keyed by queue row, so legacy queue tables need no `ALTER`, and keys are opaque UTF-8 strings without NUL bytes, limited to 191 bytes, and one worker filter accepts at most 1024 distinct keys. Configure matching keys consistently on every upgraded worker: workers built before placement filtering do not consult the side table and can still claim placed rows during a mixed-version rollout. Placement is a scheduling contract, not an authentication, tenant or sandbox boundary.

### Access control, quota, triggers and JSON-RPC

`Config.Auth` installs an `Authenticator`. `serve.BearerAuth` is a static-token implementation for tests and small deployments; OIDC or mTLS can be adapted by implementing the interface. A `Principal` carries tenant, user and scopes (`threads:read`, `threads:write`, `threads:approve`, `tenant:admin`). With auth enabled, thread ids use the `tenant/user/thread` namespace; ids generated by the server are placed in the caller's namespace, cross-namespace access is hidden as 404, and approval/reconciliation require `threads:approve` unless the caller is tenant admin.

`Config.Quota` admits work before it is queued for single-process queues; distributed SQL-backed runners admit on the executing worker so lease ownership is not duplicated across processes. `serve.MemoryQuota` provides process-local concurrent-run, runs-per-minute and token-per-minute limits. Token accounting uses invocation-scoped `agent.Result.Usage` when providers report it, so durable replay does not charge the same response twice; nested agents and provider-hidden usage remain best-effort. Distributed deployments should implement a shared `QuotaPolicy` instead of relying on process-local memory.

`Config.Triggers` starts cron/interval/custom triggers with the server, and `Config.Webhooks` exposes `POST /v1/triggers/{id}`. Webhook callers need write access to the configured target thread. A webhook template may use `{{body}}` to interpolate the raw JSON payload; richer payload mapping belongs in host-specific trigger extensions.

`Server.ServeStdio` serves newline-delimited JSON-RPC 2.0 over stdio, and `GET /v1/rpc` upgrades to the same protocol over WebSocket. Methods mirror the REST surface (`threads.create/get/entries/resume/reconcile/steer/fork`, `runs.create/get/cancel/stream`, `agents.list`); `runs.stream` emits `run.event` notifications before its final response. Stdio is a trusted local transport and bypasses `Authenticator` namespace checks; WebSocket callers authenticate during the HTTP upgrade.

### Local debugging API and CLI

The debugging surface is always explicit opt-in: include `serve.SurfaceDev` in `Config.Surfaces` (even the nil default does not enable it). It exposes log projections under `/v1/dev` for thread lists, branch trees, timelines, estimated model context, recorded model I/O and observed token usage (including persisted auxiliary model calls). Reads require the normal thread read authorization. `fork` and `resume` are available only when `Config.DevWrite` is true and the caller has the same write/approval scope as the native endpoints.

The same surface embeds a browser UI at `/v1/dev/`. The static shell is served without thread data and uses a strict same-origin CSP; enter a Bearer token in the UI when the server has authentication enabled. It includes thread filtering, the branch tree with fork forms at durable boundaries, execution timeline, context inspector, model I/O, usage, approvals, branch comparison, extension diagnostics and an inferred workflow operation chain. Automatic refresh is opt-in. Outcome-unknown effects are not approval prompts: reconcile them through the native reconcile endpoint after checking the external system.

Extension diagnostics are available when registration metadata supplies `serve.AgentDiagnostics`; `serve.DiagnosticsFor` adapts an already-built deep agent created with `deep.WithExtensions`. The endpoint never builds an agent just to inspect it. The workflow view is explicitly inferred from durable execution entries; it is not the exact topology of a `flow.StateGraph` unless a future host supplies workflow metadata.

The prototype CLI serves a JSONL log directory on loopback and consumes the same HTTP API:

```sh
threads3 dev --store ~/.threads3/devlogs --addr 127.0.0.1:7733
threads3 dev --watch --store ~/.threads3/devlogs --addr 127.0.0.1:7733
threads3 logs --server http://127.0.0.1:7733 my-thread
threads3 tree --server http://127.0.0.1:7733 my-thread
threads3 fork --server http://127.0.0.1:7733 my-thread <durable-entry-id> new-thread
```

`threads3 dev` never binds a non-loopback address; pass `--allow-write` to enable fork/resume. `--watch` is for framework source development: run it inside the threads3 module; it rebuilds the embedded UI and Go binary, then restarts the loopback server when watched source files change. Restarting kills in-flight HTTP work, while durable threads and pending approvals remain in the log. `THREADS3_DEV_SERVER` supplies the default server URL and `THREADS3_DEV_TOKEN` the default bearer token; the CLI refuses to send a token over plain HTTP to a non-loopback host. Because the main module intentionally does not link SQLite, the prototype CLI uses JSONL directories; deployments using SQL stores should expose the same `/v1/dev` API from their host service. Recorded model I/O comes from `agent.Config.RequestLog`; redaction is recursive key-based best effort rather than proof that arbitrary strings contain no secrets.

### Coding agent profiles, trust and headless runs

`threads3 code` is both an interactive TUI and an embeddable coding-agent composition in `x/code`. Extension profiles are loaded once at startup. The project layer is `<project>/.threads3/profile.yaml`; the user layer is `<configdir>/profile.yaml` (the same `THREADS3_CONFIG_DIR` / XDG config location used by the rest of threads3). Rows are composed in that order, so a user row with the same `id` replaces the project row's `use`/`enabled` fields or its complete `config` object.

A project profile is code and is fail-closed until trusted. Inspect it, then pin the exact current bytes:

```sh
threads3 trust --workdir /path/to/project
```

The digest is stored in `<configdir>/trusted-code-profile.json`. Editing `.threads3/profile.yaml` invalidates the pin and the next `threads3 code` invocation fails with instructions to review and trust the new contents. User profiles live in user-owned configuration and do not need a pin.

The CLI ships two declarative factories:

```yaml
extensions:
  - id: project-rules
    use: code/prompt
    config: {text: "Always run go test before committing."}
  - id: tests
    use: code/command
    config: {name: test-reminder, text: "Run go test ./... before handoff."}
```

`code/prompt` contributes a prompt section; `code/command` contributes a TUI slash command (`/test-reminder` in this example). Applications embedding `x/code` can register richer factories with `ext.Define` and pass a booted host through `code.Config.Extensions`. Exec-class extension tools are wrapped in the same workspace sandbox injection as built-in exec tools and remain governed by the outer approval policy.

For CI and other non-interactive hosts, run one durable input without the TUI:

```sh
threads3 code --workdir /path/to/project --model openai:gpt-5 -p "fix the failing test" --output json
```

The JSON result is a single line with `thread`, `status`, `text` and optional `usage`, `pending` and structured `output`. Text file and image references such as `@note.txt` are expanded before input is committed. With the default `ask` approval mode, writes can finish in `paused` status with pending approval details; CI jobs that intend to execute writes should explicitly choose `--approve-mode auto` (or `yolo` only in disposable workspaces). `--continue` continues the project's latest session; `--resume` is interactive and cannot be combined with `-p`.


---

## 6. Model Catalog, Routing and Cross-Provider Threads

`model/catalog.DefaultCatalog()` is the embedded offline catalog generated from public model metadata. Use `Lookup` for one `provider:model`, `List` with `catalog.Filter` for capability search, and `catalog.Merge` to overlay private or corrected entries. Prices are per million tokens; `Pricing.Tiers` models long-context rate changes. Set `PriceKnown` for an explicit zero price so a free private model is distinguishable from missing price data. The data is a snapshot, so cost output is an estimate and is marked partial when usage or a price card is missing.

Provider strings support the virtual models `auto:cheap` and `auto:capable`:

```go
m, err := provider.Open("auto:cheap")
```

`auto:cheap` filters configured candidates by the request's media, tools, structured-output/thinking needs and estimated context size, then picks the cheapest suitable candidate. It falls back only when a candidate fails before producing any stream event. Applications that need their own policy construct `router.Pool` and wrap it with `router.NewVirtual`.

When a thread continues on a different vendor, adapters call `model.ConvertRequest` on a copy of the request. Native signed or encrypted reasoning round-trips only within the same wire protocol. Foreign reasoning is dropped by default; set `req.Options[model.ForeignThinkingOption]` to `"text"` to retain it as clearly marked unsigned text. OpenAI-compatible chat targets receive textual references for tool-result media they cannot consume. Do not treat converted foreign reasoning as a cryptographically resumable provider state.

---

## 7. Security Guardrails: Taint, Egress, Secrets and Audit

Security controls are explicit composable options; they do not change existing agents implicitly.

```go
a, err := deep.Open("openai:gpt-5",
	deep.WithMiddleware(security.Taint(security.TaintOptions{
		Decision: policy.DecisionAsk, // use policy.DecisionDeny for stricter hosts
		WarnOnInjection: true,
	}), security.Egress(security.EgressOptions{})),
	deep.WithVault(vault.EnvVault("THREADS3_SECRET_")),
)
```

- Tool results, fetched pages, files and sub-agent output are untrusted data. `security.Taint` pauses or rejects high-risk write/exec/external tools once a branch contains such data. The injection detector is heuristic; absence of a match is not a safety proof.
- Declare outbound rules in `tool.Spec.Egress` and construct network clients with `netguard.Client(netguard.Options{Egress: policy})` so redirects are checked too. The durable execution boundary scans URL literals after secret substitution; `security.Egress` installs deployment overrides and enables the tainted-context sensitive-URL guard (including exact resolved secrets), but network tools still need the transport-level guard.
- Keep credentials as `{{secret:name}}` in model-visible input. `agent.Config.Vault` / `deep.WithVault` resolve them inside the durable tool boundary and redact exact values before results are memoized. Environment and file backends are built in; cloud vaults implement `vault.Vault` externally. Tools that forward input as prompts rather than consuming credentials set `tool.Spec.PreserveSecretTemplates`.
- Enable `log.CheckpointingStore` for periodic ed25519-signed audit anchors. Use `threads3 audit verify --store DIR --pubkey KEY THREAD` and `threads3 audit export` for JSONL stores; SQL deployments can call `log.VerifyChain` and `log.ExportChain` directly.
- Sign extension profile rows with `ext.SignRow` and load them with `ext.BuildTrusted`/`BootTrusted`. In-process capabilities are admission and audit metadata, not a sandbox; use process isolation for hostile extensions.
- Regression cases are available as `security.InjectionCases` or `evals.SecurityInjectionDataset`.
