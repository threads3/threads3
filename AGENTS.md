# threads3 — framework agent notes

Module: `github.com/threads3/threads3`, Go 1.26. Standalone open-source Go agent framework (`log` → `durable` → `agent` → `deep`/`team`, typed `flow`, cross-cutting `ext`, `store`, storage/model/sandbox/OTel integrations). Embed the library directly or use `x/serve` as an optional service layer. `deep/host` is the generic seam for assembling serializable `agent.Definition` values into harnesses.

## Documentation Map

- **User & developer docs** (checked by `internal/doccheck`): `README.md`, `docs/README.md` (index), `docs/choosing.md`, `docs/guides.md`, `docs/deep-middleware.md`, `docs/migration.md`, `cookbook/README.md`, `tools/bench/README.md`.
- **Governance & API pins:** `CHANGELOG.md`, `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `api/README.md` (`api/*.txt`).
- **Internal package notes** (read before editing a package; keep each under 16 KB):
  - Core layers: `log/AGENTS.md`, `durable/AGENTS.md`, `agent/AGENTS.md`, `deep/AGENTS.md` (`deep/AGENTS-filesystem.md`, `deep/AGENTS-skills.md`, `deep/AGENTS-integrations.md`).
  - Capabilities & integrations: `assets/AGENTS.md`, `improve/AGENTS.md`, `ext/AGENTS.md`, `flow/AGENTS.md`, `hooks/AGENTS.md`, `memory/AGENTS.md`, `rag/AGENTS.md`, `tools/coding/AGENTS.md`, `integrations/AGENTS.md`.

## Package Layout

- `doc.go` — root `package threads3` GoDoc overview.
- `schema/` — blocks, messages, usage, events, error codes (foundation, no deps). `BlockDocument` (PDF), `BlockAudio`, `BlockVideo` (`Capabilities.Accepts`, `Block.Omitted()`).
- `model/` — streaming model interface + retry helper; `NewStream`, `FromFunc`, `Authorizer`, `CaptureDo` (`StreamIdle`); `model/modeltest` = the stream contract. `tools/bench/` = comparison scripts.
- `tool/` — tool spec/call/result, registry, JSON-schema validation; `tool.Renamed`, `tool.Typed[In]`, `tool.ReadOnly`/`Write`/`External`/`New`/`UserError`.
- `policy/` — mode + rules → allow/ask/deny (`Rule.Command`, `Spec.Classify`, `policy.Stricter` intersects allow rules so looser configs never bypass stricter modes).
- `agent/` — serializable agent definitions plus the durable conversational agent (`New`, persistent input loop, onion `WrapModel`/`WrapTool` middleware, atomic `ToolOutcome.Entries`, approvals, streaming, request log); `agent/mwtest` checks middleware determinism and mutation rules.
- `assets/` — versioned prompt/skill/agent/profile/dataset/tool-description assets (`Store`, git/SQL backends, labels, deterministic rollout routing); `assets/agentmw` records exact refs in model-step log entries.
- `sandbox/` — fail-closed exec sandbox: Seatbelt (darwin) / bwrap (linux; symlink-resolved); unavailable elsewhere. Signals are sandbox-scoped.
- `backend/` — virtual filesystem backend protocol (`Backend`, `Executor`, `Grepper`, `Filesystem` on `os.Root`, `LocalShell`, `Composite`); `backend/backendtest` contract suite.
- `netguard/` — dial-time SSRF guard (`Client(opts)`, `Blocked`, strict `SameOrigin`) plus method/host/port egress policies enforced per round trip.
- `vault/` — secret reference contract, env/file backends, execution-boundary substitution and exact-value redaction.
- `security/` — composable agent guardrails (taint policy, injection warnings/quarantine, egress input checks) and the indirect-injection corpus: see `security/AGENTS.md`.
- `deep/` — Deep Agents-style batteries-included agent on `agent` (planning, filesystem backends, sync/async sub-agents, skills, memory, harness profiles, MCP); `deep/host/` assembles serializable `agent.Definition` values into harnesses: see `deep/AGENTS.md`.
- `deep/interpreter/` — **separate Go sub-module** (`github.com/threads3/threads3/deep/interpreter`): QuickJS/wazero interpreter (`fastschema/qjs`), opt-in so the main module links no WASM runtime.
- `ext/` — extension system (`docs/design-ext.md`): `Host` / `Registry`, reversible registrations, three-domain events, YAML profiles; `deep.WithExtensions`: see `ext/AGENTS.md`.
- `evals/` — evaluation composition layer (datasets, scorers, experiments, capture/replay helpers, simulated users, CI gates): see `evals/AGENTS.md`.
- `improve/` — durable self-improvement composition (feedback signals, attribution, structured asset patches, optimizer proposals, regression gates, publication and rollback): see `improve/AGENTS.md`.
- `team/` — durable multi-agent composition (`AgentTool`, same-thread `Transfer`/`Router`, workflow helpers, typed `Task` guardrails): see `team/AGENTS.md`.
- `flow/` — typed durable state graphs compiled onto `durable` (`StateGraph[S]`, reducers, static/conditional/Send routing, keyed interrupts, retry and concurrency/recursion limits): see `flow/AGENTS.md`.
- `skills/` — skill catalog (`*/SKILL.md`, `LoadFS`/`Merge`/`Watch`, `skill_write`).
- `memory/` — long-term memory stores + memory tools: see `memory/AGENTS.md`.
- `hooks/` — PreToolUse/PostToolUse tool hooks (`hooks.json`, sha-pinned project hooks, declarative `hooks.Policy`): see `hooks/AGENTS.md`.
- `mcp/` — stdlib-only MCP client + `mcp/mcptool` + `mcp/mcpserver` (stdlib MCP server over stdio/HTTP + `AgentTool`).
- `rag/` — retrieval on `kv` (loaders incl. docx, splitter, `Index`, `SearchHybrid` BM25+RRF, `SearchTool`): see `rag/AGENTS.md`.
- `rag/pdf/` — **separate Go sub-module**: PDF loader.
- `tools/coding/`, `tools/web/` — coding workspace helpers and guarded web tools.
- `log/` — append-only, tree-structured thread log (typed conversation and execution entries, single-writer `Handle` + `Flush` barrier, memory/JSONL/SQL stores, `BuildView`, `log/logtest` contract). Imports only `schema` and `model`. `session/` is the deprecated type-alias compatibility facade.
- `durable/` — deterministic durable execution on `log` (`Run`, `Step`, `Await`, `Effect`, `Go`, `Child`, `Version`; replay snapshots, outcome-unknown reconciliation, `durabletest` contract): see `durable/AGENTS.md`.
- `kv/` — long-term key-value store contract, memory implementation, TTL/indexing helpers; `kv/storekv` adapts SQL-backed framework stores; `kv/kvtest` is the contract suite.
- `store/` — backend-agnostic persistence contracts for task/run records and KV/leases (`Store`, `Tx`, `KVStore`/`KVTx`), shared SQL implementation pieces (`store/sqlstore`, internal `internal/sqlkv`), and the `store/storetest` contract suite. Core thread history is stored through `log.Store`.
- `x/code/` — terminal coding-agent foundation (workspace tools/context/sessions/approval modes) on `deep`; `x/code/tui` is the Bubble Tea interactive shell.
- `x/tracing/` — unified execution callbacks plus stdlib-only tracing exporters (`otel`, `langfuse`, `langsmith`, `openinference`, `cozeloop`): see `x/tracing/AGENTS.md`.
- `x/rag/` — portable retrieval component contracts and durable indexing pipeline (`x/rag/AGENTS.md`); vector database adapters are separate modules under `x/rag/indexer`.
- `x/serve/` — prototype service kernel and REST/SSE adapter (agent registry/catalog, bounded in-memory run queue, thread/run endpoints, approvals, reconcile, steering, forks, entries): see `x/serve/AGENTS.md`.
- `cmd/threads3/` — loopback local debugging CLI prototype (`dev`, `logs`, `tree`, `fork`) over the opt-in `/v1/dev` API plus the stdio `sdk` server.
- `sdk/` — Python/TypeScript JSON-RPC protocol clients, canonical wire schema/generated types, packaging script inputs and cross-language contract trace.
- `integrations/` — model adapters, cloudauth, embeddings, browser, OTel (`integrations/otel` + sub-module `integrations/otel/otelsdk`), sandboxes, stores (**separate sub-modules** `integrations/store/sqlite`, `integrations/store/postgres`, `integrations/store/mysql`): see `integrations/AGENTS.md`.
- `i18n/`, `version/` — localization primitives and semantic version contract.
- `cookbook/` — runnable core-library examples.
- `internal/` — shared internals (`apicheck`, `apierr`, `clip`, `configdir`, `doccheck`, `frontmatter`, `htmltext`, `id`, `layering`, `mcptest`, `patchapply`, `sse`, `sqlkv`, `tokens`, `trustpin`).

## Verify

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
for os in linux darwin windows; do GOOS=$os GOARCH=amd64 go vet ./...; done
for m in integrations/store/sqlite integrations/store/postgres integrations/store/mysql deep/interpreter rag/pdf integrations/otel/otelsdk integrations/sandbox/modal x/rag/indexer/pgvector x/rag/indexer/qdrant x/rag/indexer/milvus x/rag/indexer/chroma x/rag/indexer/elasticsearch x/rag/indexer/redis x/rag/indexer/weaviate x/rag/embedder/cohere x/rag/embedder/voyage x/rag/embedder/jina x/rag/reranker/cohere x/rag/reranker/voyage x/rag/reranker/jina x/rag/loader/webpage x/rag/loader/tabular x/rag/loader/notion x/rag/loader/confluence x/rag/loader/github x/rag/loader/gcs x/rag/loader/s3; do
  (cd "$m" && go vet ./... && go test -race -count=1 ./...)
done
./scripts/release-check.sh
./scripts/pgtest.sh
./scripts/mysqltest.sh
```

## Conventions

- The main module has eight direct dependencies (`go.mod`):
  - `charm.land/bubbles/v2` — maintained textarea and viewport widgets for `x/code/tui`.
  - `charm.land/bubbletea/v2` — event loop and input handling for `x/code/tui`.
  - `charm.land/lipgloss/v2` — terminal styling for `x/code/tui`.
  - `github.com/coder/websocket` — WebSocket transport for `x/serve` JSON-RPC.
  - `github.com/robfig/cron/v3` — scheduling for `x/serve` triggers.
  - `github.com/santhosh-tekuri/jsonschema/v6` — JSON Schema validation for tools and evaluators.
  - `github.com/yuin/goldmark` — Markdown parsing for section-level asset patches.
  - `go.yaml.in/yaml/v3` — YAML parsing for extension profiles and eval CI configuration.
- Add a well-maintained third-party dependency when it clearly beats hand-rolled code, and say why in the PR. Heavy optional drivers/runtimes live in independent sub-modules (`integrations/store/sqlite`, `integrations/store/postgres`, `integrations/store/mysql`, `deep/interpreter`, `rag/pdf`, `integrations/sandbox/modal`, `integrations/otel/otelsdk`).
- Tests never touch the real home: set `THREADS3_CONFIG_DIR` (see `internal/configdir`).
- Public APIs of the core packages are pinned in `api/*.txt` (`go test ./internal/apicheck`).
- Main module links no SQLite (`internal/layering` checks it).
