# threads3 — agent notes

Module: `github.com/threads3/framework`, Go 1.25.

## Layout

- `schema/` — blocks, messages, usage, events, error codes (foundation, no deps). `BlockDocument` (PDF: MediaType + Data + Name): anthropic sends `document`, openai chat `file` / responses `input_file` only with `Config.Documents` (presets: official OpenAI, OpenRouter; else a text note), `Capabilities.Documents` gates fallback candidates; `read_file` returns PDFs (≤10 MiB, `%PDF-`) as a document block, A2A raw PDF parts too.
- `model/` — streaming model interface + retry helper.
- `internal/sse`, `internal/apierr`, `internal/flock`, `internal/id`, `internal/tokens`, `internal/configdir`, `internal/mcptest`, `internal/htmltext` (shared HTML→text), `internal/trustpin` (sha-pinned project-config trust) (fake MCP servers) — shared internals.
- `version/` — `version.Version` const reported to peers (MCP clientInfo).
- `blob/` — content-addressed blob store (`blob:sha256:…`) for offloaded tool output.
- `sandbox/` — exec sandbox: Seatbelt (darwin) / bwrap (linux); unavailable elsewhere. Signals are sandbox-scoped (seatbelt `deny signal` + `allow signal (target same-sandbox)`, bwrap `--unshare-pid`): a sandboxed `kill <pid>` cannot reach user processes; own children still die.
- `integrations/model/{anthropic,openai,fake}` — net/http-only model adapters + scripted model.
- `tool/` — tool spec/call/result, registry, JSON-schema validation. `tool.Typed[In]` derives the input schema from a Go struct (`json`/`desc`/`enum` tags; omitempty/pointer → optional; nested structs/maps/slices/time.Time) and decodes calls with DisallowUnknownFields → `invalid arguments` IsError.
- `policy/` — mode + rules → allow/ask/deny. `Spec.Classify(input)` maps a call to a policy class (bash → `git_discard` for checkout/restore/reset --hard/clean/stash drop); classified inputs match only `name:class`, `name:*` or `*` rules (plain `name` never unlocks); unmatched: plan/full-auto deny, suggest/auto-edit ask with `reason` on the approval event.
- `agent/` — Definition + canonical digest. `Definition.OnRefusal` ("" | "fail"): a reply with `stop_reason: refusal` tries the next fallback model (agent turns: `laterCandidate` in `worker.go`, even after provisional deltas; graph model nodes too); when all refused, "fail" → `model_refused` (`refusalErr`), "" keeps it as the answer (`refusal_test.go`).
- `graph/` — durable workflow graphs: 7 node kinds (`Node.Model` per model node, validated against `Registry.Models`; `Cond` ops eq/ne/exists/truthy/falsy/contains/not_contains/starts_with/ends_with/gt/gte/lt/lte/empty/not_empty; parallel nests, branch steps replay/resume on recovery), `{{key}}` templates, reducers, `Validate`/`Digest`; retry / timeout / on_error / defaults / cache: `graph/AGENTS.md`. Must NOT import `runtime` (runtime imports graph).
- `instructions/` — project instruction loading (AGENTS.md chain, durable injection).
- `skills/` — skill catalog (`*/SKILL.md` frontmatter, progressive loading via `skill` tool). `Definition.Skills` (names/globs, empty = all; a sub-agent without its own inherits its parent's) selects from the engine catalog (`Catalog.Filter`; prompt listing, `skill` tool via the run's definition, include_tools gating); `Engine.SetSkills` swaps the catalog live (needs `Config.Skills` at New); `skills.Watch` re-scans dirs by `Fingerprint` — `local.Open` runs it on the default dirs (5 s). `LoadFS`/`Merge`: skills from any fs.FS (resources path-contained). `Config.SkillWriter` registers `skill_write` {name, description, instructions, files} (external_write; builds SKILL.md; the host stores/refuses and reloads).
- `commands/` — custom slash commands: `<workspace>/.threads3/commands/**/*.md` (project) + `<configDir>/commands/**/*.md` (user), namespaced by dirs (`git/pr.md` → `git:pr`), `description`/`argument-hint` frontmatter, `$ARGUMENTS`/`$1..$9` expansion.
- `memory/` — long-term memory: project entries in the store, user entries in `<configDir>/memories.json` (locked, atomic); `memory_write`/`memory_search`/`memory_delete` tools.
- `mcp/` — stdlib-only dual-era MCP client (modern 2026-07-28 per-request `_meta` + legacy 2025-11-25 handshake) over stdio & Streamable HTTP; `mcp/mcptool` adapts server tools into the registry.
- `store/` — backend-agnostic records + tx interfaces; `store/storetest` = contract suite.
- `integrations/store/sqlite/` — modernc.org/sqlite backend (WAL, single writer, `BEGIN IMMEDIATE`).
- `integrations/store/postgres/` — pgx/v5 backend (READ COMMITTED, tx-retry on 40001/40P01, advisory-lock coordinator guard).
- `scripts/pgtest.sh` — throwaway PG 17 cluster + `THREADS3_PG_DSN` test run (runtime suite swaps stores via `testStore`).
- `runtime/` — engine: scheduler, turn loop, approvals, steer/enqueue, watch, recovery, sub-agents, graphs, background processes, reconciliation, fork, state-dir protection: see `runtime/AGENTS.md`.
- `Engine.SetModel/RemoveModel/ModelNames`: models can be (un)registered at run time (RWMutex-guarded map; runs resolve their model every turn, a removed model fails the next call with `capability_missing`).
- `tools/web/` — `web_fetch` (guarded GET + htmltext, untrusted-data warning wrapper) + `web_search` (SearXNG `THREADS3_SEARXNG_URL` / Brave `BRAVE_API_KEY`, key never logged); domain approval via `<configDir>/web-allow.json` (`web-allow.json` mtime-cached) + Classify `new_domain`/`query` driving policy ask/deny.
- `tools/coding/` — built-in tools: read/write/edit_file, list_dir, glob, grep, bash (incl. `run_in_background`), todo_write. Foreground bash streams combined output as `tool.output` events ({call_id, seq, chunk, truncated?}; throttled 4 KiB / 400 ms, 256 KiB cap per call; live view only — the tool result stays authoritative). Tool-emitted events are published to watchers immediately. Runtime-provided tools `task`/`skill`/`bash_output`/`kill_process`/`read_blob` are registered by the engine. Pluggable file backends (design 21 T3, `backend.go`): `coding.ToolsWith(Mount{Prefix:"/task/", Backend})` routes absolute paths under a prefix of read/write/edit_file, list_dir, glob, grep to a `Backend` (Read / atomic Update / recursive List, namespaced by the Call) — bash never sees them; descriptions mention the mounts; the tools implement `tool.LocalRouter` so mounted paths run in the engine even for remote environments; `MemoryBackend` for tests; `local.Config.FileMounts`. The platform mounts `vfiles` (/task/, /agent/ in pstore). `local.Open` always mounts `runtime.ResultsMount` (`/results/<sha256>.txt` = offloaded tool output, read-only, read_blob's task rule, listing = refs named in the task's call results) and sets `Config.ResultsMount` so offload markers name the file too.
- `netguard/` — shared SSRF guard (`Client(opts)` + `Blocked`): dial-time control refusing loopback/private/link-local/CGNAT/multicast/unspecified + IPv4-mapped equivalents unless `AllowPrivate`; redirect cap + non-http(s) refuse + `SameOrigin` option. Used by tools/web + platform nettools/toolsets.
- Middleware (`runtime/middleware.go` hook API + `runtime/middleware_exec.go` execution, `middleware/` built-ins + `Stack`, `govern/` governance layer + `govern/remote` external protocol; `runtime`/`middleware` never import `govern`): see `middleware/AGENTS.md`.
- `ask_user` (`runtime/askuser.go`, offered when the definition lists it): a question (+ options) that always becomes an approval (any mode, reason class `question`); approving with `answer` added to the arguments returns "The user answered: …"; rejecting = declined; a model-filled answer is refused. Platform chat renders it as a question card (options + free text).
- Approvals: `Engine.DecideBatch` + `POST /v1/approvals/decisions {decisions:[...]}` apply several verdicts in one transaction (all or nothing); platform and app show 全部批准/全部拒绝 when a turn has more than one pending call.
- General agent: `<configDir>/middleware.json` (govern.Config) loads at startup and is edited live via `GET/PUT /v1/app/settings/middleware` (`Engine.SetMiddleware`); Settings → 中间件 shows it above the shell middleware.
- `modelio/` + `model/capture.go` — raw provider exchanges: adapters send through `model.CaptureDo` (records method, URL without query, request body, streamed response, ≤2 MiB each; never headers); `runtime.Config.ModelIO`/`RecordModelIO` pick the runs, `model.io` events carry `modelio.Summary` (kind turn|graph|compact|wrapup), `Engine.ModelIO` + `GET /v1/runs/{id}/model-io[/{xid}]`. `runtime.Config.DefaultSandbox`/`RequireSandbox`: servers default empty sandboxes and refuse unsandboxed exec.
- `integrations/sandbox/e2b` — `runtime.RemoteExecutor` running bash/read/write/edit_file/list_dir/glob/grep (todo_write stays local) in one E2B sandbox per (scope, task, env) via E2B's HTTP API + envd Connect RPC (stdlib only); idle reaper, max live sandboxes, recreate on expiry; output formats shared with `tools/coding` (`FormatRead`, `ApplyEdit`, `MatchGlob`, `BashResult`, `NewOutputStream`). Live test: `go test -tags live ./integrations/sandbox/e2b/ -run Live` (needs `E2B_API_KEY`). `remote.Router` dispatches environments by prefix.
- `hooks/` — PreToolUse/PostToolUse tool hooks: `hooks.json` (user + sha-pinned project via internal/trustpin `trusted-hooks.json`), `bash -c` commands run outside the sandbox/tx, deny/ask tighten-only, post hooks append `[hook]` output; `runtime.Config.Hooks`, `hook.ran`/`hook.error` events; CLI `threads3 hooks ls|trust`. Declarative per-agent policy: `hooks.Policy` (rules deny/ask on PreToolUse; redact/append/error/truncate on PostToolUse; selectors = tool globs ∪ effect classes; `Validate`/`ParsePolicy`/`NewPolicyRunner`) is parsed from `Definition.Extensions` by a host-provided `runtime.Config.DefinitionHooks` resolver (`local.Config` passes it through) and merged with the engine-wide runner via `Engine.hooksFor` (strictest Pre wins, Post chains, `PostOutcome.Text` rewrites the stored result); evaluation is in-process, never a shell.
- `local/` — `local.Open`: flock + SQLite + engine in one call; `Client.Skills()/Instructions()/MCPStatus()/ConfigDir()/Workspace()` expose the same loaders the engine uses.
- `cmd/threads3` — CLI; `cookbook/` — runnable examples (`NN-name/main.go` each with `run(ctx,live,out)` + test; shared `cookbook/internal/demo` picks fake-or-live models).
- `server/` — HTTP+SSE API (notes: `server/AGENTS.md`); `client/` — Go SDK for it; `acp/` — Agent Client Protocol server (notes: `acp/AGENTS.md`).
- `presets/` — shared coding-agent definition, system prompt, sandbox roots and provider resolution (CLI, server and evals all use it).
- `evals/coding/` — coding eval set (`testdata/tasks`, hidden tests, independent `grade.sh`, `selftest.sh`) and runner `cmd/evalrun`. Run `./evals/coding/selftest.sh` after editing any task.
- `research/` — general research reference: notebook (sources / verbatim evidence / claims), search (corpus, SearXNG), fetch, machine-checked report (`research.Check`). `presets.ResearchDefinition`, CLI `threads3 research`.
- `evals/research/` — research eval (fictional-entity corpora, `grade` package, runner `cmd/researchrun`).
- `server/` `GET /v1/usage?bucket=hour|day` adds `series` (contiguous UTC buckets: runs by outcome, tokens, active time); `serveapp` catalog entries accept `pricing {input_per_mtok, output_per_mtok, cache_read_per_mtok}` (USD) and `Env.PublicURL`.
- `a2a/` — A2A 1.0 server (JSON-RPC binding, stdlib): Task↔run, contextId↔task; `serve --a2a`. Push notifications (`push.go`: one `Pusher` per host — `Config.Push`; configs persisted (file / Load+Save, credentials masked on read), ≤10 per task, SSRF-guarded client, statusUpdate-only payloads (`application/a2a+json`, `Authorization` from `authentication`, `X-A2A-Notification-Token`), 3 attempts, dropped at a terminal state, `Start` resumes; `configuration.taskPushNotificationConfig` on SendMessage); `Config.ExtendedCard` (GetExtendedAgentCard; none → -32004, false → -32007); file parts in: raw png/jpeg/gif/webp ≤5 MiB → image block (content-sniffed), PDF ≤10 MiB → document block, textual ≤256 KiB UTF-8 → `<file>` text, url → a reference text (never fetched), others -32005.
- `trigger/` — cron/`@every` schedules + webhooks (`/v1/hooks/{id}`, hook-token auth); deterministic per-slot request ids.
- `integrations/store/mysql/` — MySQL 8.4 prototype (go-sql-driver/mysql; utf8mb4_0900_bin, generated-column active-run index, clientFoundRows, GET_LOCK guard). `scripts/mysqltest.sh` (podman/docker) runs contract + runtime suites.
- `remote/` — remote execution (design 11): `Hub` (server side, implements `runtime.RemoteExecutor`, long-poll device channel `/v1/device/*`), `Registry` (devices.json, hashed tokens), `Device` (executor loop with write-ahead journal → exactly-once per op id). CLI `threads3 device`, `threads3 devices`, `--remote … --env DEVICE`.

## Verify

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
go build ./cmd/threads3
./scripts/pgtest.sh                          # Postgres adapter + runtime suite on a temp cluster
./scripts/mysqltest.sh                       # MySQL adapter + runtime suite in a throwaway container
go test -tags live ./local/ -run Live -v   # needs ANTHROPIC_API_KEY, OPENAI_API_KEY or OPENROUTER_API_KEY
```

Live tests pick a provider from env: Anthropic → OpenAI → OpenRouter.
`THREADS3_LIVE_MODEL` overrides the OpenRouter model (default
`nvidia/nemotron-3-ultra-550b-a55b:free`). Keys come only from env vars —
never write them into files.

## Conventions

- No vendor SDKs; only third-party deps: `modernc.org/sqlite`, `santhosh-tekuri/jsonschema/v6`, `github.com/jackc/pgx/v5` (Postgres only), `github.com/go-sql-driver/mysql` (MySQL prototype only), `github.com/fastschema/qjs` (+ `tetratelabs/wazero`; the js_eval interpreter only, design 21 T2). MCP is implemented from the spec on stdlib (`mcp/`), no MCP SDK.
- Tests never touch the real home: set `THREADS3_CONFIG_DIR` (see `internal/configdir`).
- All side effects go through runtime tool calls — never bypass the engine.
- The authoritative design docs live in `../agent-design-v0.3/` (07-m1-design.md for M1, 06-review-v0.4.md for M0).
