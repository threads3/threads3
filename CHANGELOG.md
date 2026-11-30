# Changelog

All notable changes to the framework will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) once `v1.0.0` is released. While pre-1.0, breaking changes are called out under `Changed` / `Removed` and tracked in [docs/migration.md](docs/migration.md).

## [Unreleased]

### Added
- **Append-only session log (`session`, experimental):** a typed, tree-structured event log for agent conversations (Pi session trees / DeepSeek Harness session log). Entries are validated on `Append` (built-in types `Message`, `Injected`, `System`, `Model`, `Compaction`, `ContextEdit`, `BranchSummary`, `Label`, `TurnStart`, `TurnEnd`, `ToolDispatch`, `Usage`; namespaced extension types via `session.Register`); `Handle` is single-writer with `Flush` as the durability barrier; `NewMemory` and `NewJSONL` (flock-guarded writers, torn-tail recovery, versioned generations with adjacent migrations) stores; `Fork`; `BuildView` / `Load` derive the model context of a branch (compaction, branch-relative context edits, system prompt and tool patches); `Interrupted` / `Closers` analyse and close unfinished turns; `Projection` / `Project` for pure derived views. `session/sessiontest` is the store contract suite plus a projection purity check.
- **Session log side channel (`agentkit.WithSessionLog`, `deep.WithSessionLog`):** records what the model sees — model and settings, system prompt, tools, messages of every request (after all middleware), and every committed reply — into a `session.Store`, one session per thread (sub-agents included), so each request is reconstructable with `session.Load`. New messages are appended; request-only middleware edits become context edits, retried model steps branches, rewritten history a verified reset. `agentkit.NewSessionLog`, `SessionLog{Store, Strict, MaxOpen}`, `SessionID`, `Close`; a recording failure is noted (`middleware_note` "session_log") unless `Strict`. Incremental: about +40 µs per turn on an 800-turn thread (`BenchmarkLongThreadSessionLog`).
- **Session-loop threads (`agentkit.WithSessionStore`, `deep.WithSessionStore`, experimental):** an alternative thread runtime that keeps a thread's conversation as the session log's `Message` entries — the single copy, so `session.Load` shows the thread exactly as the model sees it — and the scheduler's steps, task outcomes, pauses, answers, journal entries and effect marks as `agentkit.*` entries; a thread resumes from the log alone after a crash. The agent's graph, middleware and tools are unchanged: every hook, the model call and each tool call run as tasks with kernel semantics (`kernel.RunTask`: `Interrupt`/`InterruptFor` pauses, `Journal`, `BeginEffect`/`Reconcile`, `Emit`), a finished task is never run again, and an interrupted non-idempotent side effect still asks for a verdict instead of re-running. The session's write handle is the thread lock — across processes too on `NewJSONL` — honoring `WithMultitask`; durability modes map onto `Flush` (sync flushes every outcome; an effect mark is always flushed first). New input while a step is paused drops it like the kernel does, and message entries no task outcome claims (a torn append) are hidden. `session.BuildView` implements `add_messages` semantics (replace by id, consecutive tool-result messages merge in call order, `RemoveAll` as an empty compaction), so the view is the conversation state. Deep agents propagate the store to their sub-agents (one session per thread). Not with `WithCheckpointer`/`WithCommit` (no host transaction; build projections from the session instead); `Graph()` then describes the topology only. `THREADS3_AGENTKIT_SESSION=1` moves agents without their own checkpointer onto the session loop (the agentkit/deep suites run in both modes).
- **`kernel` task primitives:** `kernel.RunTask` runs a node outside a compiled graph with full task semantics (`TaskEnv` carries identity, resume answers, journal, effect marks, runtime), `TaskOutcome`/`TaskInterrupt` report results and pauses, `ErrNoCommitter` rejects `OnCommit` hooks without a transaction; `State.Apply` applies one step's writes through channel reducers; `Input` accessors (`Writes`, `Resumed`, `ResumedEach`, `Err`, `IsContinue`). These let external schedulers (the session loop) reuse the kernel's interrupt/journal/effect machinery instead of reimplementing it.
- **SQL session store (`session.NewSQL`, experimental):** a `session.Store` over `database/sql` (SQLite, PostgreSQL, MySQL dialects; `SQLDDL` is the idempotent schema — two tables plus the shared lease table) with write ownership enforced by a lease row per session: at most one writer across every process sharing the database, a crashed holder's lease expires (`SQLLeaseTTL`, renewed while open), and every append is one committed transaction re-checked against the lease, so a stalled holder never commits after a takeover (`ErrOwnershipLost`; reads of committed entries stay available). The contract suite runs against all three backends in their integration modules.
- **Session-loop recovery snapshots:** the session scheduler writes an `agentkit.snapshot` record every 16 commits (atomically with its commit) carrying the non-message channel state; recovery adopts the latest snapshot on the branch instead of folding every commit in the log, so recovery no longer folds every scheduler record in the log.- **Incremental session projections (`session.Advance`, `session.AdvanceSession`, `session.Tracked`):** catch a pure projection up to the end of the active branch, folding only new entries; when the branch diverged under the cursor (a retry or dropped pending work) the view rebuilds from scratch, which projections support because they are pure. Hosts persist the tracked cursor next to their projection rows.
 The remaining cold-invoke floor is decoding the conversation itself (the model request needs it), so the win is largest on tool-heavy threads where scheduler records dominate the entry bytes.

## [0.3.1] - 2026-11-24

### Added
- **Middleware chain introspection (`Agent.Chain` & `kernel/inspect`):** `(*agentkit.Agent).Chain()` (and embedded `(*deep.Agent).Chain()`) returns the agent's active `agentkit.ChainInfo`; `Agent.InspectHandler` automatically populates `inspect.Options.Chain`, serving `GET /chain` and a dedicated **Middleware** tab in the embedded debugger UI.
- **Developer guides, root GoDoc & production cookbook:** added `doc.go` (`package threads3` for `pkg.go.dev`), `docs/guides.md`, `docs/deep-middleware.md` (both verified by `internal/doccheck`), and `cookbook/10-production-agent` (multitask, fallback, cost budget, `a.Chain()`, HITL approval, and `KindOutcomeUnknown` crash reconciliation).
- **`agentkit/agenthttp` production endpoints:** added `GET /healthz`, `POST /continue` (`ContinueRequest`, SSE-capable crash/checkpoint resumption), and optional multimodal `Parts` (`Part`) on `POST /chat`.
- **PDF image extraction (`rag/pdf`):** added `pdf.Image` and `pdf.ExtractImages` to extract JPEG (`DCTDecode`) and 8-bit RGB/Gray `FlateDecode` image objects with page numbers from PDFs.
- **Release pipeline hardening:** wired `./scripts/release-check.sh` and sub-module test runs into `.github/workflows/release.yml` and added `scripts/bump-version.sh` to keep `version/version.go` and all 8 sub-module `go.mod` pins aligned.

### Fixed
- **Storage documentation consistency:** updated remaining comments and README lines that still described SQLite as the default checkpointer after the v0.3.0 zero-SQLite module split.

## [0.3.0] - 2026-11-23

### Added
- **Production HTTP middleware (`agentkit/agenthttp`):** `WithBearerAuth`, `WithAuth`/`PrincipalFrom`, `WithRateLimit`, `WithConcurrencyLimit`, `WithCORS`, and `Chain` for deploying library agents directly behind `net/http`.
- **Hybrid RAG retrieval & embedding presets:** `rag.Index.SearchHybrid` (semantic + BM25 Reciprocal Rank Fusion) with `rag.ToolConfig.Hybrid`, plus `integrations/embedding/openai` presets (`Ollama`, `Gemini`, `OpenRouter`, `FromEnv`).
- **Sequential core-library cookbook (`cookbook/01`–`09`):** renumbered Track 1 examples sequentially and added offline runnable examples for `agenthttp`, `mcpserver`, `agentkit/multi`, and `rag` + `agentkit/evals`.
- **Expanded API snapshot coverage:** added `agentkit/agenthttp`, `agentkit/trajectory`, `deep/host`, `graph/kernelgraph`, `rag`, `mcp`, and `store` to `api/*.txt` (`internal/apicheck`).
- **`apply_patch` coding tool:** several files added, updated (hunks located by context lines, whitespace-tolerant), renamed or deleted in one call, in the Codex patch format; validated as a whole before anything is written. Part of `deep.CodingTools`; deep agents get it when `FilesystemConfig.Tools` lists `deep.ToolApplyPatch`. Parser / planner in `tools/coding` (`ParsePatch`, `PlanPatch`, `PatchPaths`).
- **Minimal kernel persistence interface (`store.KernelStore`):** `store.KernelStore` and `store.KernelStoreOf(Store)` expose just `KernelTx` transactions for library-mode checkpointers and KV stores without requiring engine domain tables.
- **Crash-recovery chaos tests:** deterministic fault-injection tests across `kernel` and `agentkit` fail storage at every checkpoint/record boundary and verify exactly-once tool execution and `KindOutcomeUnknown` reconciliation on recovery.
- **Release hygiene:** added `NOTICE` (Apache-2.0) and `scripts/release-check.sh` to validate version tags, sub-module pins, API golden files, and documentation links before release.
- **Developer experience (DX) ergonomics:**
  - `Agent.StreamCollect` / `StreamChatCollect` stream events to a callback and return the final `*Result` (with `Thread`, `Text()`, `Usage()`, `Approvals()`, and `State`) in one call without a follow-up `State` lookup.
  - `Agent.Thread(id)` / `Agent.NewThread()` lightweight session handle (`t.Chat`, `t.StreamChatCollect`, `t.Approve`, `t.Reject`, `t.Decide`, `t.Continue`, `t.State`); symmetric `Agent.Reject` / `Agent.Decide`, `RejectAll`, and `(*Result).Approvals()`.
  - `deep.OpenWith(spec, deep.ProviderOptions{...}, opts...)` for per-tenant keys/endpoints/HTTP clients without leaving package `deep`, plus `agentkit.WithDebug(w)` / `deep.WithDebug(w)` for one-line human-readable terminal traces.
  - `tool.NoArgs` for zero-argument tools and `min`/`max`/`pattern`/`default` struct tag derivation in `tool.Typed` / `tool.SchemaOf`.
- **Framework capability additions:**
  - **Cost-aware pricing & budgets:** `model.Pricing`, `model.PriceTable`, `model.DefaultPricing()`, and `prebuilt.CostBudget` (USD spend tracking with soft-threshold fallback model routing and hard-cap tool-free wrap-up).
  - **Tool & semantic caching:** `prebuilt.ToolCache` (canonical JSON input + TTL cache for read-only tools) and `prebuilt.SemanticCache` (`kvstore.Store`-backed similarity response cache).
  - **Native stdlib MCP Server (`mcp/mcpserver`):** exposes `tool.Tool` slices and `agentkit`/`deep` agents (`mcpserver.AgentTool`) over stdio and Streamable HTTP speaking both modern (`2026-07-28`) and legacy (`2025-11-25`) MCP handshakes.
  - **Library evaluation runner (`agentkit/evals`):** datasets, concurrent `Pass@k` sampling, deterministic graders (`Contains`, `NotContains`, `ExactMatch`, `Regex`, `JSONValid`, `Trajectory`), fail-closed `LLMJudge`, latency P50/P95, token/cost estimation, and terminal table reporting.
  - **Durable timers, external event waits & checkpoint upcasting (`kernel`):** `kernel.Sleep`/`SleepUntil`, `kernel.WaitEvent`/`WaitEventAs`, `kernel.PendingWaits`, `kernel.Scheduler` (`PollOnce`, `Deliver`, `Run`), and `kernel.WithUpcaster` for zero-downtime state/node-name migration of persisted threads.
  - **Multi-agent patterns & streaming partial structured output:** `agentkit/multi` (`NewSwarm` sticky-handoff team and `ParallelEnsemble` concurrent consensus/synthesis) and `agentkit.ParsePartialJSON[T]` / `agentkit.StreamOutput[T]` for incremental structured UI updates.

### Changed
- **Focused pure-library module:** extracted the multi-tenant host engine, HTTP/A2A/ACP servers, declarative governance layer, evals, and `threads3` CLI out of `github.com/threads3/threads3` into the companion `github.com/threads3/runtime` module; single-consumer host packages moved to their owning apps.
- **Host assembly bridge moved to `deep/host`:** moved `Host`, `Assemble`, `FromDefinition`, `Harnesses`, `NewHarnesses`, `EngineAgent`, `EngineDefinition`, `BackgroundRuns`, `ExtDeep`, and `SubAgentTools` out of package `deep` into `github.com/threads3/threads3/deep/host` to keep `deep`'s application-facing API lean.
- **Zero-SQLite core module & SQLite sub-modules:** extracted `integrations/store/sqlite` and `kernel/checkpoint/sqlite` into independent Go sub-modules alongside `deep/interpreter`, `rag/pdf`, `integrations/store/postgres`, `integrations/store/mysql`, `integrations/sandbox/modal`, and `integrations/otel/otelsdk`. The main module now depends only on `santhosh-tekuri/jsonschema/v6` (`-tags threads3_nosqlite` is no longer needed; `deep.New` defaults to in-memory checkpoints unless `WithCheckpointer`, `WithStore`, or `RegisterDefaultStore` is configured). Promoted shared SQL building blocks to `store/kernelsql` and `store/sqlstore`, eliminating vendored copies across store sub-modules.
- **Database server-clock thread leases:** `storesaver` passes zero time so PostgreSQL (`clock_timestamp()`) and MySQL (`CURRENT_TIMESTAMP(3)`) evaluate thread-lease expiry on the database clock instead of caller wall clocks, preventing NTP-skew takeovers.
- **Per-saver isolated checkpoint cache:** `kernel`'s resolved delta-checkpoint cache is now partitioned by `Saver` identity with an O(1) eviction list, preventing cross-saver/cross-key plaintext sharing.

### Security
- **`checkpoint.Encrypted` context-bound AAD (`enc:v2:`):** AES-256-GCM sealing now binds `(thread_id, checkpoint_id, field/key)` into AAD to prevent cross-thread/cross-channel ciphertext swapping while staying backwards-compatible with legacy `enc:v1:` entries on read.
- **`mcp.OAuth` SSRF guard & concurrent refresh coalescing:** defaults to `netguard.Client` (blocking private/loopback/metadata discovery targets unless a custom `HTTPClient` is provided), validates discovery URLs, and serializes per-key token refreshes so concurrent calls never trigger OAuth 2.1 refresh-token-rotation revocations.
- **`kernel/inspect` CSRF protection:** mutating `POST` endpoints reject cross-origin/cross-site browser requests and non-JSON `Content-Type` payloads.
- **`mcp` SSE memory cap & `agenthttp` headers/status mapping:** `readSSEResponse` caps accumulated multi-line SSE payloads at 16 MiB; `agenthttp` maps `schema.Code` errors to proper HTTP statuses (400/404/409/429/501/504) and sets `X-Accel-Buffering: no` and `X-Content-Type-Options: nosniff`.
- **`policy.Stricter` allow-rule intersection:** allow rules from a looser config are preserved only when permitted by both configs, preventing an allow rule from bypassing a stricter mode (e.g. `suggest`) or `full-auto`'s classified-input refusal.
- **`netguard.SameOrigin` strict origin checks:** redirect `SameOrigin` now verifies scheme, case-insensitive hostname, and effective port (`80`/`443` defaults), blocking HTTPS-to-HTTP downgrades and cross-port redirects.
- **`sandbox/bwrap` symlink resolution:** bubblewrap arguments now resolve symlinks consistently with Seatbelt across workspace, read/writable roots, and deny/allow paths.

### Fixed
- **`agentkit` checkpointer/lease errors in guarded tools:** `toolNode` now propagates `kernel.BeginEffect` storage failures and `kernel.ErrLeaseLost` as step errors (allowing safe crash recovery) instead of swallowing them as `IsError` tool results sent back to the model.

## [0.2.0] - 2026-11-22

### Added
- **Persistent approval rules:** package `permissions` keeps allow / ask / deny rules in `<configDir>/permissions.json` (user), `.threads3/permissions.local.json` (project, private) and `.threads3/permissions.json` (shared with the repository: its allow rules apply only after the user trusts that exact file; deny and ask rules always). `local.Open` evaluates them at every approval gate, so edits apply mid-run (`Client.Permissions()`; `Suggest` proposes a command-prefix rule for an approved bash call).
- **User-defined sub-agents:** package `agents` loads `<name>.md` files (frontmatter `description`, optional `tools` / `model`) from `.threads3/agents/` and `<configDir>/agents/` (project overrides user); `local.Open` offers them to `task` (`Client.Agents()`, `Config.NoAgents`).
- **The public API is pinned:** `api/*.txt` snapshots every exported name of the public packages (`internal/apicheck`), so breaking changes show in review and must land in CHANGELOG / migration notes (`THREADS3_UPDATE_API=1 go test ./internal/apicheck` accepts them).
- **Durability benchmarks:** the fan-out and long-thread benchmarks take a `saver=sqlite` dimension — a durable thread costs ~0.1–0.3 ms per recorded step vs in-memory (`tools/bench`).
- **Fuzz targets for the model adapters:** each decoder (Anthropic SSE, OpenAI chat and Responses, Gemini) is fuzzed for panics, termination and marshal-valid output.
- **`deep` without SQLite:** threads stay durable by default (SQLite at `.threads3/deep.db`), and programs that keep them in PostgreSQL or MySQL (`deep.WithStore`) or elsewhere can build with `-tags threads3_nosqlite` to leave SQLite out of the binary (≈6 MB and its compile time); an agent then has to name its store.
- **Custom model providers in a few lines:** `model.FromFunc(info, caps, fn)` turns any request → message function (a non-streaming API, a local model, a router) into a `model.Model`; `model.NewStream` is the streaming plumbing (deltas, `message_done`, cancellation on `Close`) every adapter shares.
- **Contract suites for extensions:** `model/modeltest` (`modeltest.Stream`, `Check`) checks the stream contract agents rely on — every built-in adapter's tests now run it; `backend/backendtest` (`backendtest.Run`) checks a `backend.Backend` (and `Executor` / `Grepper` when implemented).
- **Credentials from code:** `provider.OpenWith(spec, provider.Options{Getenv, APIKey, BaseURL, HTTPClient})` — per-tenant keys, gateways and instrumented HTTP clients without touching the process environment; `provider.RegisterWith` factories receive the client (`provider.Env`); `Spec.HTTPClient`; `bedrock`/`vertex`/`azure` `FromEnvWith`.
- **Errors match codes:** `errors.Is(err, schema.CodeRateLimited)` (`schema.Code` is an `errors.Is` target).
- **OpenTelemetry SDK bridge:** module `integrations/otel/otelsdk` (`otelsdk.Middleware`) traces agentkit / deep agents through the application's TracerProvider and MeterProvider — spans nest under the invoking request, sub-agents under their tool call — with the GenAI metrics `gen_ai.client.token.usage` and `gen_ai.client.operation.duration`; a module of its own, so the framework keeps no OpenTelemetry dependency.
- **Trace propagation:** `otel.ContextWithParent` / `otel.Propagate` put library-mode agent spans into the caller's W3C trace; `otel.TraceParent(ctx)` gives tools their span for outgoing requests.
- `threads3 version` prints the framework version, Go toolchain and build revision.
- Fuzz targets for the policy command allowlist, backend path cleaning and confinement, and typed tool decoding; pkg.go.dev examples for approvals, sub-agents, the interpreter, `provider.OpenWith`, `model.FromFunc` and trace propagation.
- Documentation: concurrency safety of `kernel.Runnable`, `agentkit.Agent` and `deep.Agent`; README sections on extending the framework and running it in production.

### Changed
- **Segmented checkpoints:** every 64th checkpoint of a thread is an anchor — a delta against the previous anchor — instead of a full copy, and only every 64th anchor is full, so the bytes a long thread stores grow linearly (4200 steps of 100-byte items: 16 MB → 2.7 MB; an 800-turn agentkit thread allocates 35 → 24 MB). The stored form is unchanged: threads written by 0.1 read and continue, and 0.1 reads threads written by 0.2. `WithHistoryLimit(n)` may keep up to n + 127 checkpoints (the delta chains of the kept ones).
- **The engine package is `engine`** (was `runtime`, which shadowed the standard library's): `github.com/threads3/threads3/engine`, same API — `engine.Engine`, `engine.Config`, `engine.New`. Rename the import and the `runtime.` qualifier in files importing the threads3 package.
- **The QuickJS interpreter is opt-in:** `deep.WithInterpreter` takes a `deep.Interpreter`; the QuickJS one is `interpreter.New(interpreter.Config{…})` in package `deep/interpreter` (was `deep.WithInterpreter(deep.InterpreterConfig{…})`). Programs that do not use it no longer link QuickJS/wazero (≈4.5 MB smaller deep binaries); `internal/layering` keeps it that way.
- `trace` span names are English formats localized through `i18n` (the Chinese ones moved to `i18n/zh`).

### Fixed
- The framework builds on Windows again: `agentkit/prebuilt` and `deep` reached `hooks`, which used Unix-only process-group calls. Background processes and the exec sandbox remain darwin/linux features; CI now vets every package (tests included) for linux, darwin and windows.
- `backend.Filesystem`: concurrent writes of one file no longer fail (each write has its own temporary file; temporaries are hidden from listings).
- `deep.StoreBackend` and `deep.StateBackend` keep files that are not UTF-8 (images, PDFs) intact instead of replacing invalid bytes (`FileData.Data`, `FileData.Bytes`).
- OpenAI Responses: streamed reasoning summaries are no longer duplicated in the final message, and summary parts are separated by newlines in the stream as in the message.
- `backend.Clean` is idempotent (a path like `"/a/. /"` cleaned to a different path on a second pass).
- `integrations/sandbox/modal` requires a published framework release instead of `v0.0.0`, so the module can be fetched outside this repository.

### Security
- `golang.org/x/text` v0.29.0 → v0.41.0 (GO-2026-6629, GO-2026-5970; reachable through the PostgreSQL store and `rag/pdf`). CI runs `govulncheck`.
- `integrations/sandbox/modal`: `golang.org/x/net` v0.58.0 → v0.60.0 (GO-2026-6603, GO-2026-6611, GO-2026-6612, GO-2026-6617, reachable through the Modal SDK's gRPC client). The fix needs Go 1.26, so the Modal module now requires Go 1.26; the framework itself still supports Go 1.25.

### CI and releases
- Tests run on the oldest supported Go (1.25) and the newest; a macOS job runs the Seatbelt sandbox; `govulncheck` on every change.
- Tags publish a GitHub release (`.github/workflows/release.yml`): the tag must match `version.Version` and have a CHANGELOG section (`version` test), and the `threads3` CLI is attached for linux/darwin/windows × amd64/arm64 with checksums.

## [0.1.0] - 2026-11-22

First public release.

### Added
- **Layered agent APIs:** `kernel` (durable Pregel state graphs, subgraphs, node cache, functional `@entrypoint`/`@task` API, `DurabilitySync`/`Async`/`Exit`, `BeginEffect`/`Reconcile`, cross-process thread leases, `kernel/inspect` debugger UI), `agentkit` (tool-calling agents, middleware hooks, `Restrict` permissions, `mwtest` contract checker, `prebuilt` middleware, typed state schemas, structured output), and `deep` (one-call deep agent with planning, filesystem backends, sync/async sub-agents, skills, memory, QuickJS interpreter, harness profiles, MCP).
- **Declarative workflows on the kernel:** `graph/kernelgraph` compiles stored `graph.Graph` JSON documents onto the durable kernel.
- **Zero-SDK model and protocol integrations:** stdlib-only adapters for Anthropic, OpenAI (Chat & Responses), Gemini, Azure OpenAI, Vertex AI, Amazon Bedrock (Converse Stream), OpenAI-compatible vendors, MCP (stdio & Streamable HTTP), A2A 1.0, ACP, AG-UI, A2UI 1.0, and OTLP/HTTP OpenTelemetry export.
- **Storage & retrieval:** SQLite, PostgreSQL (with pgvector), and MySQL backends for engine state, checkpoints (`storesaver`), and long-term `kvstore`; `rag` loaders, splitter, index, and `search_documents` tool.
- **Sandboxing & remote execution:** local Seatbelt (macOS) / bubblewrap (Linux) exec sandbox, SSRF guard (`netguard`), remote device hub, and remote sandbox drivers (E2B, Docker/Podman, Daytona, Runloop, plus standalone Modal module).
- **CLI & serving:** `threads3 new` project scaffolder, `threads3 inspect`, `serve.Run` for serving Go-built deep agents over HTTP/A2A, and runnable `cookbook/` examples.
- **Developer experience & testing:** concise typed tool constructors (`tool.ReadOnly`, `tool.Write`, `tool.External`, `tool.New`, `tool.UserError`), single-package `deep` ergonomics (`Chat`, `StreamChat`, `StreamText`, `Approve`, multimodal `PromptWith`/`ImageFile`/`PDFFile`/`ImageURL`, re-exported event kinds and approval helpers), first-class `EventToolStart` / `EventToolResult` stream events, built-in `prebuilt.Logging` (`slog`) middleware, lightweight zero-engine HTTP+SSE adapter (`agentkit/agenthttp`), one-call debugger helpers (`InspectHandler` / `ServeInspector`), scripted testing DSL (`fake.Script`, `fake.Call`, `fake.Reply`) with `agentkit/agenttest` assertions, sentinel provider errors (`provider.ErrNoProvider`, `provider.ErrMissingAPIKey`), and `serve.Agent` / `serve.Config.ModelSpec`.
- **Documentation & engineering policies:** `SECURITY.md`, `CONTRIBUTING.md`, `LICENSE` (Apache-2.0), categorized `cookbook/README.md`, and automated doc/layering checks.

[Unreleased]: https://github.com/threads3/threads3/compare/v0.3.1...HEAD
[0.3.1]: https://github.com/threads3/threads3/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/threads3/threads3/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/threads3/threads3/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/threads3/threads3/releases/tag/v0.1.0
