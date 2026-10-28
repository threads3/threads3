# threads3 — agent notes

Module: `github.com/threads3/framework`, Go 1.25.

## Layout

- `schema/` — blocks, messages, usage, events, error codes (foundation, no deps).
- `model/` — streaming model interface + retry helper.
- `internal/sse`, `internal/apierr`, `internal/flock`, `internal/id`, `internal/tokens`, `internal/configdir`, `internal/mcptest`, `internal/htmltext` (shared HTML→text), `internal/trustpin` (sha-pinned project-config trust) (fake MCP servers) — shared internals.
- `version/` — `version.Version` const reported to peers (MCP clientInfo).
- `blob/` — content-addressed blob store (`blob:sha256:…`) for offloaded tool output.
- `sandbox/` — exec sandbox: Seatbelt (darwin) / bwrap (linux); unavailable elsewhere. Signals are sandbox-scoped (seatbelt `deny signal` + `allow signal (target same-sandbox)`, bwrap `--unshare-pid`): a sandboxed `kill <pid>` cannot reach user processes; own children still die.
- `integrations/model/{anthropic,openai,fake}` — net/http-only model adapters + scripted model.
- `tool/` — tool spec/call/result, registry, JSON-schema validation. `tool.Typed[In]` derives the input schema from a Go struct (`json`/`desc`/`enum` tags; omitempty/pointer → optional; nested structs/maps/slices/time.Time) and decodes calls with DisallowUnknownFields → `invalid arguments` IsError.
- `policy/` — mode + rules → allow/ask/deny. `Spec.Classify(input)` maps a call to a policy class (bash → `git_discard` for checkout/restore/reset --hard/clean/stash drop); classified inputs match only `name:class`, `name:*` or `*` rules (plain `name` never unlocks); unmatched: plan/full-auto deny, suggest/auto-edit ask with `reason` on the approval event.
- `agent/` — Definition + canonical digest.
- `graph/` — durable workflow graphs: 7 node kinds (`Node.Model` per model node, validated against `Registry.Models`; `Cond` ops eq/ne/exists/truthy/falsy/contains/not_contains/starts_with/ends_with/gt/gte/lt/lte/empty/not_empty; parallel nests, branch steps replay/resume on recovery), `{{key}}` templates, reducers, `Validate`/`Digest`. Must NOT import `runtime` (runtime imports graph).
- `instructions/` — project instruction loading (AGENTS.md chain, durable injection).
- `skills/` — skill catalog (`*/SKILL.md` frontmatter, progressive loading via `skill` tool).
- `commands/` — custom slash commands: `<workspace>/.threads3/commands/**/*.md` (project) + `<configDir>/commands/**/*.md` (user), namespaced `git:pr`, `description`/`argument-hint` frontmatter, `$ARGUMENTS`/`$1..$9` expansion.
- `commands/` — custom slash commands: `<workspace>/.threads3/commands/**/*.md` (project) + `<configDir>/commands/**/*.md` (user), namespaced by dirs (`git/pr.md` → `git:pr`), `description`/`argument-hint` frontmatter, `$ARGUMENTS`/`$1..$9` expansion.
- `memory/` — long-term memory: project entries in the store, user entries in `<configDir>/memories.json` (locked, atomic); `memory_write`/`memory_search`/`memory_delete` tools.
- `mcp/` — stdlib-only dual-era MCP client (modern 2026-07-28 per-request `_meta` + legacy 2025-11-25 handshake) over stdio & Streamable HTTP; `mcp/mcptool` adapts server tools into the registry.
- `store/` — backend-agnostic records + tx interfaces; `store/storetest` = contract suite.
- `integrations/store/sqlite/` — modernc.org/sqlite backend (WAL, single writer, `BEGIN IMMEDIATE`).
- `integrations/store/postgres/` — pgx/v5 backend (READ COMMITTED, tx-retry on 40001/40P01, advisory-lock coordinator guard).
- `scripts/pgtest.sh` — throwaway PG 17 cluster + `THREADS3_PG_DSN` test run (runtime suite swaps stores via `testStore`).
- `runtime/` — engine (model-supplied tool_use ids are normalized before the assistant message is persisted: empty / not `^[A-Za-z0-9_-]{1,64}$` / duplicating an earlier id in the message / already taken in `tool_calls` → `id.New("call")`; the persisted message carries the rewritten id — `callid_test.go`) (stall signals in `stall.go`: repeated identical tool_results get a stop-circling note, and near the turn budget a nudge is appended to the final message — both request-time only, never persisted; `procs.go` `AwaitStarted` fails fast on background commands that die at start) (`agent.Definition.Workdir` = per-run working directory for tools/sandbox/reconcile; must lie strictly inside `Config.WorkdirRoots` (symlinks resolved, never a root itself), re-checked at dispatch, forced onto sub-agents/graph agent nodes; `workdir.go`) (`Config.GraphSource` resolves extra graphs by name — must be immutable per name; `Engine.ValidateGraph/ValidateGraphSet` validate a graph against registered tools/funcs/agents) (`message.completed` events carry `model`, `started_at`, `duration_ms`, `usage` of the model call): scheduler, turn loop, approvals, steer/enqueue, watch, recovery, sub-agents (`task`), skill loading, background-process leases (`procs.go`), human reconciliation of unknown-effect calls (`reconcile.go`), memory tools, process inspection for UIs (`processes.go`: `Processes`, `ProcessTail` without moving the agent's cursor, `KillProcess` → `process.killed` event, `RunsOfTask`, `ModelInfo`); graph runs fold node time into `ActiveTime` in `graphCommit` (per-attempt `since`), graph execution (`graphexec.go`/`graphnodes.go` — shares the `dispatchCall` pipeline with agent turns).
- Graph `map` node (`graph.KindMap`): `Items` (state path of a JSON array), `Graph` (child run per item), `ItemKey`/`IndexKey`, `Concurrency` 1-4, `MaxItems` (default 50, max 200, over the limit is a node error), `Out` (array of the child's Output per item, in order). Items run through `execGraphSeq` with branch keys `m:<node>#<iter>:<i>`, so recovery replays finished items. `Graph.InitState` seeds state after `input` (omitted from encodings when empty — existing digests are unchanged).
- State-dir protection: the engine sets `tool.Call.HiddenPaths=[StateDir]` / `HiddenReadable=[StateDir/skills]` on every call; coding tools refuse (`path is not accessible`) or omit hidden paths after symlink resolution (`tools/coding/hidden.go`). Sandboxed exec gets `Spec.DenyRead=[StateDir]` / `AllowRead=[StateDir/skills]`; `Spec` also has `RestrictReads`+`ReadRoots` (read allowlist) and `NoLocalNetwork` (no loopback/unix sockets). Seatbelt rule order: global deny → allowlist → DenyRead → AllowRead (later wins); bwrap: tmpfs over DenyRead, AllowRead re-bound read-only, RestrictReads binds only system dirs + roots.
- `Engine.SetModel/RemoveModel/ModelNames`: models can be (un)registered at run time (RWMutex-guarded map; runs resolve their model every turn, a removed model fails the next call with `capability_missing`).
- Fork: `SubmitRequest.Fork{RunID, BeforeSeq}` (runtime `forkPrefix` in `api.go`) starts a NEW task from a terminal source run's active context before the user message at BeforeSeq (rejects compacted ranges, non-terminal sources, non-user/tool_result-only targets; foreign scope → not_found; copied history gets the uncovered-tool_use closing; no instruction/memory injection unless nothing is copied). Policy `plan` (`policy.ModePlan`): read_only allowed, everything else denied (no allow rule can loosen it), strictest in `Stricter`.
- `tools/web/` — `web_fetch` (guarded GET + htmltext, untrusted-data warning wrapper) + `web_search` (SearXNG `THREADS3_SEARXNG_URL` / Brave `BRAVE_API_KEY`, key never logged); domain approval via `<configDir>/web-allow.json` (`web-allow.json` mtime-cached) + Classify `new_domain`/`query` driving policy ask/deny.
- `tools/coding/` — built-in tools: read/write/edit_file, list_dir, glob, grep, bash (incl. `run_in_background`), todo_write. Foreground bash streams combined output as `tool.output` events ({call_id, seq, chunk, truncated?}; throttled 4 KiB / 400 ms, 256 KiB cap per call; live view only — the tool result stays authoritative). Tool-emitted events are published to watchers immediately. Runtime-provided tools `task`/`skill`/`bash_output`/`kill_process`/`read_blob` are registered by the engine.
- `netguard/` — shared SSRF guard (`Client(opts)` + `Blocked`): dial-time control refusing loopback/private/link-local/CGNAT/multicast/unspecified + IPv4-mapped equivalents unless `AllowPrivate`; redirect cap + non-http(s) refuse + `SameOrigin` option. Used by tools/web + platform nettools/toolsets.
- `runtime/middleware.go` + `middleware/` — replay-safe middleware: `ModelPreparer` (request-only edits, deterministic from history), `ModelWrapper` (around the fallback/retry chain), `ToolWrapper` (around local+remote execution; input never swapped after policy/approval); onion order; decisions → `middleware.applied` events. Built-ins: `ToolLimit`, `ToolRetry`, `ClearToolResults`, `DynamicPrompt`, `ToolSelector`, `ModelLimit`; `ModelCall.Finish` ends the run without a model call (jump-to-end); `State` (for `StatefulMiddleware`) is durable task-scoped key/value state persisted as `middleware.state` events; `middleware.Config` is the strict JSON form (`Parse`/`Build`). `Config.Middleware` / `Config.DefinitionMiddleware`. Approvals accept edited arguments (`Decision.Input`, `POST /v1/approvals/{id}/decisions {input}`): schema + policy deny + pre-hooks re-checked, `Calls().Update` persists input/args_hash, the result is prefixed with the arguments that ran, `approval.resolved` carries `edited`/`original_args_hash`.
- `modelio/` + `model/capture.go` — raw provider exchanges: adapters send through `model.CaptureDo` (records method, URL without query, request body, streamed response, ≤2 MiB each; never headers); `runtime.Config.ModelIO`/`RecordModelIO` pick the runs, `model.io` events carry `modelio.Summary` (kind turn|graph|compact|wrapup), `Engine.ModelIO` + `GET /v1/runs/{id}/model-io[/{xid}]`. `runtime.Config.DefaultSandbox`/`RequireSandbox`: servers default empty sandboxes and refuse unsandboxed exec.
- `integrations/sandbox/e2b` — `runtime.RemoteExecutor` running bash/read/write/edit_file/list_dir/glob/grep (todo_write stays local) in one E2B sandbox per (scope, task, env) via E2B's HTTP API + envd Connect RPC (stdlib only); idle reaper, max live sandboxes, recreate on expiry; output formats shared with `tools/coding` (`FormatRead`, `ApplyEdit`, `MatchGlob`, `BashResult`, `NewOutputStream`). Live test: `go test -tags live ./integrations/sandbox/e2b/ -run Live` (needs `E2B_API_KEY`). `remote.Router` dispatches environments by prefix.
- `hooks/` — PreToolUse/PostToolUse tool hooks: `hooks.json` (user + sha-pinned project via internal/trustpin `trusted-hooks.json`), `bash -c` commands run outside the sandbox/tx, deny/ask tighten-only, post hooks append `[hook]` output; `runtime.Config.Hooks`, `hook.ran`/`hook.error` events; CLI `threads3 hooks ls|trust`. Declarative per-agent policy: `hooks.Policy` (rules deny/ask on PreToolUse; redact/append/error/truncate on PostToolUse; selectors = tool globs ∪ effect classes; `Validate`/`ParsePolicy`/`NewPolicyRunner`) is parsed from `Definition.Extensions` by a host-provided `runtime.Config.DefinitionHooks` resolver (`local.Config` passes it through) and merged with the engine-wide runner via `Engine.hooksFor` (strictest Pre wins, Post chains, `PostOutcome.Text` rewrites the stored result); evaluation is in-process, never a shell.
- `local/` — `local.Open`: flock + SQLite + engine in one call; `Client.Skills()/Instructions()/MCPStatus()/ConfigDir()/Workspace()` expose the same loaders the engine uses.
- `cmd/threads3` — CLI; `cookbook/` — runnable examples (`NN-name/main.go` each with `run(ctx,live,out)` + test; shared `cookbook/internal/demo` picks fake-or-live models).
- `server/` — HTTP+SSE API; `client/` — Go SDK for it.
- `presets/` — shared coding-agent definition, system prompt, sandbox roots and provider resolution (CLI, server and evals all use it).
- `evals/coding/` — coding eval set (`testdata/tasks`, hidden tests, independent `grade.sh`, `selftest.sh`) and runner `cmd/evalrun`. Run `./evals/coding/selftest.sh` after editing any task.
- `research/` — general research reference: notebook (sources / verbatim evidence / claims), search (corpus, SearXNG), fetch, machine-checked report (`research.Check`). `presets.ResearchDefinition`, CLI `threads3 research`.
- `evals/research/` — research eval (fictional-entity corpora, `grade` package, runner `cmd/researchrun`).
- `server/` `GET /v1/usage?bucket=hour|day` adds `series` (contiguous UTC buckets: runs by outcome, tokens, active time); `serveapp` catalog entries accept `pricing {input_per_mtok, output_per_mtok, cache_read_per_mtok}` (USD) and `Env.PublicURL`.
- `a2a/` — A2A 1.0 server (JSON-RPC binding, stdlib): Task↔run, contextId↔task; `serve --a2a`.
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

- No vendor SDKs; only third-party deps: `modernc.org/sqlite`, `santhosh-tekuri/jsonschema/v6`, `github.com/jackc/pgx/v5` (Postgres only), `github.com/go-sql-driver/mysql` (MySQL prototype only). MCP is implemented from the spec on stdlib (`mcp/`), no MCP SDK.
- Tests never touch the real home: set `THREADS3_CONFIG_DIR` (see `internal/configdir`).
- All side effects go through runtime tool calls — never bypass the engine.
- The authoritative design docs live in `../agent-design-v0.3/` (07-m1-design.md for M1, 06-review-v0.4.md for M0).
