# threads3 — framework agent notes

Module: `github.com/threads3/threads3`, Go 1.26. Pure open-source Go agent framework library (`kernel` → `agentkit` → `deep`, declarative `graph/kernelgraph`, `store`, storage/model/sandbox/OTel integrations). The shared host/engine runtime (`engine`, `server`, `serveapp`, `local`, `govern`, `a2a`, `acp`, `remote`, `trigger`, `instructions`, `evals`, `cmd/threads3`) lives in `../runtime` (`github.com/threads3/runtime`).

## Documentation Map

- **User & developer docs** (checked by `internal/doccheck`): `README.md`, `docs/README.md` (index), `docs/guides.md`, `docs/deep-middleware.md`, `docs/migration.md`, `cookbook/README.md`, `tools/bench/README.md`.
- **Governance & API pins:** `CHANGELOG.md`, `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `api/README.md` (`api/*.txt`).
- **Internal package notes** (read before editing a package; keep each under 16 KB):
  - Core layers: `kernel/AGENTS.md` (`kernel/checkpoint/AGENTS.md`, `kv/AGENTS.md`), `durable/AGENTS.md`, `agentkit/AGENTS.md` (`agentkit/prebuilt/AGENTS.md`, `agentkit/AGENTS-output.md`), `deep/AGENTS.md` (`deep/AGENTS-filesystem.md`, `deep/AGENTS-skills.md`, `deep/AGENTS-integrations.md`).
  - Capabilities & integrations: `ext/AGENTS.md`, `graph/AGENTS.md`, `hooks/AGENTS.md`, `memory/AGENTS.md`, `rag/AGENTS.md`, `tools/coding/AGENTS.md`, `integrations/AGENTS.md`.

## Package Layout

- `doc.go` — root `package threads3` GoDoc overview.
- `schema/` — blocks, messages, usage, events, error codes (foundation, no deps). `BlockDocument` (PDF), `BlockAudio`, `BlockVideo` (`Capabilities.Accepts`, `Block.Omitted()`).
- `model/` — streaming model interface + retry helper; `NewStream`, `FromFunc`, `Authorizer`, `CaptureDo` (`StreamIdle`); `model/modeltest` = the stream contract. `tools/bench/` = LangGraph comparison scripts.
- `tool/` — tool spec/call/result, registry, JSON-schema validation; `tool.Renamed`, `tool.Typed[In]`, `tool.ReadOnly`/`Write`/`External`/`New`/`UserError`.
- `policy/` — mode + rules → allow/ask/deny (`Rule.Command`, `Spec.Classify`, `policy.Stricter` intersects allow rules so looser configs never bypass stricter modes).
- `agent/` — durable conversational loop prototype (persistent input awaits, onion middleware, exactly-once tools, steering inbox, structured output, streaming) plus the pre-existing serializable `Definition` + canonical digest used by `deep/host`; `agent/mwtest` checks deterministic non-mutating wrappers.
- `sandbox/` — fail-closed exec sandbox: Seatbelt (darwin) / bwrap (linux; symlink-resolved); unavailable elsewhere. Signals are sandbox-scoped.
- `backend/` — virtual filesystem backend protocol (`Backend`, `Executor`, `Grepper`, `Filesystem` on `os.Root`, `LocalShell`, `Composite`); `backend/backendtest` contract suite.
- `netguard/` — dial-time SSRF guard (`Client(opts)`, `Blocked`, strict `SameOrigin` checking scheme + lowercase host + effective port).
- `kernel/` — LangGraph-style durable Pregel state-graph kernel (`StateGraph[S]`, subgraphs, node cache, functional `@entrypoint`/`@task`, `DurabilitySync`/`Async`/`Exit`, `BeginEffect`/`Reconcile`, per-saver isolated delta-checkpoint cache, `kernel/inspect` debugger UI, `kernel/checkpoint`): see `kernel/AGENTS.md`.
- `kv/` — long-term JSON key-value store (`Store`, memory implementation, SQL adapter `kv/storekv`, contract suite `kv/kvtest`), independent of thread logs: see `kv/AGENTS.md`.
- `agentkit/` — LangChain `create_agent` on the kernel (middleware hooks, `Chain()`, `Restrict` permissions, `mwtest`, `agenttest`, `agenthttp`, `evals`, `multi`, `trajectory`, `prebuilt` built-ins incl. `CostBudget`/`ToolCache`/`SemanticCache`, `Thread`, `StreamCollect`, `StreamOutput[T]`, `WithDebug`): see `agentkit/AGENTS.md`.
- `deep/` — Deep Agents `create_deep_agent` on agentkit (planning, filesystem backends, sync/async sub-agents, skills, memory, harness profiles, MCP); `deep/host/` bridges `agent.Definition` assembly for host engines (`Host`, `Assemble`, `FromDefinition`, `Harnesses`, `EngineAgent`): see `deep/AGENTS.md`.
- `deep/interpreter/` — **separate Go sub-module** (`github.com/threads3/threads3/deep/interpreter`): QuickJS/wazero interpreter (`fastschema/qjs`), opt-in so the main module links no WASM runtime.
- `ext/` — extension system (prototype; `docs/design-ext.md`): `Host` / `Registry` with reversible registrations (tools, middleware, prompt sections, model providers, commands, events), `Requirer` ordering, three-domain event catalog (`SessionEvent`, `NewEvent`, `Subscribe`, `Dispatch`; built-ins `tool/before|after`, `model/before|after` via the `ext.events` seam), YAML profiles (`Define`, `ParseLayer`, `Compose`, `Dump`, `Boot`); `deep.WithExtensions`: see `ext/AGENTS.md`.
- `graph/` — durable declarative workflow graphs + `graph/kernelgraph` compiler onto `kernel`: see `graph/AGENTS.md`.
- `skills/` — skill catalog (`*/SKILL.md`, `LoadFS`/`Merge`/`Watch`, `skill_write`).
- `memory/` — long-term memory stores + `memory_write`/`memory_search`/`memory_delete` tools: see `memory/AGENTS.md`.
- `hooks/` — PreToolUse/PostToolUse tool hooks (`hooks.json`, sha-pinned project hooks, declarative `hooks.Policy`): see `hooks/AGENTS.md`.
- `mcp/` — stdlib-only dual-era MCP client (stdio & Streamable HTTP, OAuth RFC 9728/8414 with `netguard` SSRF guard and per-key refresh coalescing) + `mcp/mcptool` + `mcp/mcpserver` (stdlib MCP server over stdio/HTTP + `AgentTool`).
- `rag/` — retrieval on `kv` (loaders incl. docx, splitter, `Index`, `SearchHybrid` BM25+RRF, `SearchTool`): see `rag/AGENTS.md`.
- `rag/pdf/` — **separate Go sub-module** (`github.com/threads3/threads3/rag/pdf`): PDF loader (`ledongthuc/pdf` + `golang.org/x/text`).
- `tools/coding/`, `tools/web/` — coding workspace helpers and guarded `web_fetch`/`web_search`: see `tools/coding/AGENTS.md`.
- `log/` — append-only, tree-structured thread log (typed conversation and execution entries validated on Append, single-writer `Handle` + `Flush` barrier, `NewMemory` / `NewJSONL` / SQL stores, `BuildView` model context, `Interrupted` / `Closers`, pure `Projection`s; `log/logtest` contract): see `log/AGENTS.md`. Imports only `schema` and `model`; agentkit `WithSessionLog` records model requests into it, agentkit/deep `WithSessionStore` runs agent threads on it (the only thread runtime; kernel checkpoints remain the model for state graphs and workflows). `session/` is the deprecated type-alias compatibility facade.
- `durable/` — deterministic durable execution on `log` (`Run`, `Step`, `Await`, `Effect`, `Go`, `Child`, `Version`; replay snapshots, outcome-unknown reconciliation, `durabletest` contract): see `durable/AGENTS.md`.
- `flow/` — typed state graphs compiled onto `durable` (`StateGraph[S]`, reducers, conditional/send routing, keyed interrupts; no kernel checkpoints): see `flow/AGENTS.md`.
- `store/` — backend-agnostic persistence contract (`Store`, minimal `KernelStore`/`KernelStoreOf`, `Tx`, `KernelTx`), shared SQL building blocks (`store/kernelsql`, `store/sqlstore`), and `store/storetest` contract suite.
- `integrations/` — model adapters, cloudauth, embeddings (`openai` + Ollama/Gemini/OpenRouter presets), browser, OTel (`integrations/otel` + sub-module `integrations/otel/otelsdk`), sandboxes (`remotebox`, `e2b`, `docker`, `daytona`, `runloop`, sub-module `integrations/sandbox/modal`), stores (**separate sub-modules** `integrations/store/sqlite`, `integrations/store/postgres`, `integrations/store/mysql`; plus checkpointer sub-module `kernel/checkpoint/sqlite`): see `integrations/AGENTS.md`.
- `i18n/`, `version/` — localization primitives and semantic version contract.
- `cookbook/` — runnable core-library examples (`01-deep-agent` through `10-production-agent`).
- `internal/` — shared internals (`apicheck`, `apierr`, `clip`, `configdir`, `doccheck`, `frontmatter`, `htmltext`, `id`, `layering`, `mcptest`, `sse`, `tokens`, `trustpin`).

## Verify

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
for os in linux darwin windows; do GOOS=$os GOARCH=amd64 go vet ./...; done
for m in kernel/checkpoint/sqlite integrations/store/sqlite integrations/store/postgres integrations/store/mysql deep/interpreter rag/pdf integrations/otel/otelsdk integrations/sandbox/modal; do
  (cd "$m" && go vet ./... && go test -race -count=1 ./...)
done
./scripts/release-check.sh
./scripts/pgtest.sh
./scripts/mysqltest.sh
```

## Conventions

- Minimal main-module deps (`go.mod`): `santhosh-tekuri/jsonschema/v6` and `go.yaml.in/yaml/v3` (ext profiles); add a well-maintained third-party dependency when it clearly beats hand-rolled code, and say why in the PR. Heavy optional drivers/runtimes live in independent sub-modules (`kernel/checkpoint/sqlite`, `integrations/store/sqlite`, `integrations/store/postgres`, `integrations/store/mysql`, `deep/interpreter`, `rag/pdf`, `integrations/sandbox/modal`, `integrations/otel/otelsdk`).
- Tests never touch the real home: set `THREADS3_CONFIG_DIR` (see `internal/configdir`).
- Public APIs of the core packages are pinned in `api/*.txt` (`go test ./internal/apicheck`).
- Main module links no SQLite (`internal/layering` checks it).
