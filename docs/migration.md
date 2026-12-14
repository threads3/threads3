# Migration guide

## SQL worker assignments and queue scope validation (unreleased)

`serve.SQLQueue` now creates the additive `serve_worker_assignments` table automatically. Hosts that provision queue schema themselves instead of relying on constructor DDL must refresh and run the current `SQLQueueDDL` before using worker-assignment lifecycle operations or assignment-aware remote admission; existing queue, run, placement and worker-directory rows require no rewrite.

Queue scopes are now validated before schema opening: they must be valid UTF-8, contain no NUL and fit the 191-character MySQL key bound. Empty scopes remain accepted for compatibility. SQLite/PostgreSQL deployments that previously used longer scopes should treat them as unsupported legacy namespaces rather than attempting automatic migration; create a bounded scope for new work and drain the old queue with the exact previous deployment.

Worker assignments now also support an additive `migrating` lifecycle state. No schema migration is required because the state lives in the existing assignment row, but mixed-version workers treat the unknown state as corrupt/fail-closed rather than admitting around it. Upgrade every worker and control plane sharing one queue scope before hosts use `BeginWorkerAssignmentMigration`; the framework stores only the routing hold, so checkout/artifact transport and target validation remain host-owned operations outside the queue schema.

`x/serve.Config.WorkerAssignmentAdmission` is additive and off by default. Hosts that enable it must use a SQL queue implementing run recording and atomic assignment admission; server construction rejects memory or otherwise incompatible queues instead of silently weakening the invariant. The option changes routing authority only for registered agents with a non-empty placement: their first-use assignment is created atomically with queue publication, and migration/revocation rows reject later admissions even when a same-name local factory exists. Empty-placement agents keep the legacy unconstrained/local-wins behavior and require no migration.

## Steering message IDs (unreleased)

`agent.Steer` now interprets a non-empty `schema.Message.ID` as the idempotency identity of that steering message within the active branch of the target thread. A retry carrying the same ID, role and content is a successful no-op even after the first write answered an input wait or was copied into the model conversation; the same ID with different role/content is a state conflict. Clients that retry steering after an outcome-unknown transport response should generate one stable unique ID per logical operator message before the first attempt. Clients that do not need this protection can leave IDs empty, preserving the prior non-idempotent behavior. Existing logs require no migration, but hosts that previously reused user-message IDs for another purpose must stop reusing them across distinct steering messages.

## Durable resume retry semantics (unreleased)

`durable.Resume` remains all-or-nothing for new answers, but retrying an answer that is already present with exactly the same JSON value is now a successful no-op rather than a duplicate-answer error. This supports at-least-once service queues after uncertain crashes. Conflicting values and keys without an earlier branch-local `await` still reject the entire batch. Hosts that used the old duplicate error only as an idempotency signal can remove that workaround; no log migration is required.

## Durable reconcile retry semantics (unreleased)

`durable.Reconcile` now treats retrying a verdict already present with exactly the same verdict, note and canonical JSON result as a successful no-op rather than a duplicate-reconcile error. Hosts that need idempotence after a rerun verdict can set the additive `durable.Verdict.WriteID`: one logical write remains deduplicated even if the first verdict caused the same effect key to start a new outcome. A conflicting payload with the same write ID still fails. The additive `durable.Pending.EffectID` exposes the exact started-effect entry to operators, and `durable.Verdict.EffectID`/`log.ReconcileData.EffectID` can pin a verdict to that attempt. Service reconcile queue admission fills the field automatically; older direct `durable.Reconcile` callers that queue verdicts outside the service should propagate the pending ID rather than relying on the ordinal effect key. Existing logs require no migration; older entries simply have no write or effect ID.


## Queued reconcile worker upgrade order (unreleased)

SQL queue rows for `threads.reconcile` background execution intentionally use a wire shape that workers released before queued reconciliation cannot decode. This prevents those workers from ignoring the verdict and acknowledging the row as an empty input. During deployment, upgrade workers before or together with the control plane that can admit reconcile rows; incompatible rows are not lost, but old workers cannot execute them and compatible workers are required to drain them. Existing input and resume rows require no migration.

## Coding shell environment isolation (unreleased)

`tools/coding` shell commands no longer inherit environment variables whose underscore/dash/dot-separated name segments look secret-bearing (`KEY`, `TOKEN`, `SECRET`, `PASSWORD`, `PASSWD`, `CREDENTIAL`, or `AUTH`). This applies equally to foreground commands and managed background processes. Hosts that intentionally need one such variable in subprocesses should pass its exact name through `coding.ShellConfig.EnvPassthrough` or `x/code.Config.ShellEnvPassthrough`; ordinary non-secret build variables require no migration.

`x/code.Config.SandboxNetwork` now enables outbound networking inside the sandbox rather than requiring `outside_sandbox` execution. Network-enabled sandboxes are read-restricted by design, so host toolchain or data directories outside the workspace must be granted explicitly with `x/code.Config.SandboxReadRoots`. Shell commands and fixed-argv Git inspection receive TMPDIR pointing at a per-agent child of `x/code.Environment.ShellTempDir`; read-restricted shells preserve the host HOME spelling while receiving XDG cache and common package-manager cache variables inside that child so package managers can write disposable caches; XDG config/data/state stays host-selected. GOMODCACHE moves to scratch when it was not explicitly configured through process env or a sandbox-visible Go user settings file and GOPROXY is not off, or when the module cache is not both sandbox-visible and sandbox-writable and therefore cannot supply or accept downloaded dependencies; offline or preconfigured module storage is not silently emptied when GOPROXY is off. GOPATH itself is broader user configuration and is not replaced with scratch; explicit configured Go paths that reach permitted storage through symlinks use the canonical spelling of the same physical location so bubblewrap does not depend on unmounted intermediate aliases, while derived cache aliases either keep their visible original spelling or fall back to scratch rather than pinning per-command GOPATH semantics. Explicit `SandboxReadRoots` remain at their original paths, so rustup/pyenv-style toolchains keep resolving while unrelated home files remain hidden. Do not depend on broad host `/tmp`/TMPDIR or home-directory visibility in network-restricted sandboxes. Hosts embedding lower-level shell tools can use `coding.ShellConfig.EnvOverrides` for unconditional topology overrides and `coding.ShellConfig.SandboxedEnvOverrides` for replacements that must disappear when an approved call retries outside the sandbox.

## Tool replay and approval modes (unreleased)

New threads record tool-chain outcomes and policy decisions. Tool start/result events are transient: approval resume may deliver a result without a new start, and completed calls are silent on replay. Use committed messages to reconstruct history. Threads with pre-upgrade execution records retain the legacy tool workflow and should be resumed with their original policy. The coding TUI requires a new session to change approval mode for those threads.

## Security audit metadata (unreleased)

`schema.Block` gains additive `taint` metadata and `log.Entry` gains additive `prev_hash`; old logs remain readable and empty hashes are accepted as the migration baseline. `log.NewSQL` automatically adds `prev_hash` to existing `kernel_session_entries` tables when the database role permits `ALTER TABLE`; hosts provisioning schema themselves should refresh `log.SQLDDL` before opening the store.

Credential substitution is opt-in through `agent.Config.Vault` / `deep.WithVault`. Model-visible input keeps `{{secret:name}}` references; plaintext is resolved only inside the durable tool boundary and exact values are redacted before memoization.

## SDK JSON-RPC event casing (unreleased)

`agent.Event` and `agent.Result` now marshal with stable snake_case JSON names (`kind`, `tool_call_id`, `thread`, `status`, ...). This makes the `x/serve` JSON-RPC/SSE wire shape match the SDK protocol schema. Handwritten clients that consumed the earlier Go default capitalization (`Kind`, `ToolCallID`, `Thread`) should accept the snake_case protocol names instead; the official Python and TypeScript SDKs already normalize both forms.

## Unified memory constructor (unreleased)

The legacy per-kind memory tool constructor is renamed:

```go
// before
memory.Tools(memory.ToolsConfig{Store: store, Kinds: kinds, Access: access})

// after
memory.AccessTools(memory.ToolsConfig{Store: store, Kinds: kinds, Access: access})
```

`memory.Tools` now belongs to the unified scoped memory API and is called as `memory.Tools(unified, memory.ToolDefaultScope(...), memory.ToolAccess(...))`. The legacy `memory_write`/`memory_search`/`memory_delete` tools remain available through `AccessTools`; there is no automatic migration of legacy memory entries into `memory.Unified` in this milestone.

## Unified tracing callbacks (unreleased)

New tracing should use the callback pipeline instead of adding another middleware exporter:

```go
h := oteltrace.NewHandler(cfg, tracing.HandlerConfig{})
agent.New(agent.Config{Middleware: []agent.Middleware{agent.WithCallbacks(h)}})
```

`x/tracing/otel` reads the same standard OTLP environment variables through `FromEnv`; Langfuse and LangSmith have their own `FromEnv` helpers. Content is redacted unless `tracing.HandlerConfig.IncludeContent` is true. Model, prompt, tool input and output payloads therefore no longer depend on each vendor exporter implementing its own redaction policy.

`integrations/otel.Exporter.Middleware()` is kept for compatibility and still uses the older middleware instrumentation. It is not a breaking removal in this milestone, but new code should migrate to `x/tracing/otel`; use `integrations/otel/otelsdk` only when the application needs spans in its own OpenTelemetry SDK `TracerProvider`.

## deep context pipeline (unreleased)

The default deep context-management middleware are consolidated into one inner middleware named `context_pipeline` (`agent/contextplan`). Runtime compaction semantics are unchanged: summaries are durable `log.Compaction` entries committed atomically with the assistant reply, archives still use `/conversation_history/`, and `deep.WithoutSummarization` still disables automatic and model-invoked compaction.

Configuration replacement is narrower and more explicit:

- Replace the whole default pipeline with a middleware named `context_pipeline` (usually `contextplan.Middleware`).
- Build custom pipelines with the exported `contextplan` transforms.
- Replace only summary generation in an extension by subscribing to the interceptable `ext.EventCompactionSummarize` (`compaction/summarize`) event.
- `deep.TruncateArgs` and `deep.Summarization` remain available for custom stacks, but passing middleware with the legacy names `truncate_args`, `summarization` or `prompt_caching` no longer replaces pieces of the default pipeline because those pieces are not separate default middleware anymore.

Every successful deep model call now appends an `agent.context_plan` entry containing section/token accounting and transform decisions. The entry intentionally omits message and prompt bodies, so logs do not duplicate the conversation.

## Unreleased: `x/serve` queue lease API

The prototype `x/serve.Queue` interface is lease-oriented: implement `Dequeue(context.Context) (serve.Lease, error)` and acknowledge terminal processing with `Lease.Done`. `Server.Run` and `Server.CancelRun` now take a context as their first argument. Hosts that reinvoke one logical input after an uncertain crash should set the new `agent.Input.Key` to a stable idempotency key. The in-memory queue keeps the previous single-process behavior; use `serve.NewSQLQueue` for crash recovery across workers.


## Unreleased: team transfer control primitive

`tool.Result` gains the additive `EndTurn` field. It is reserved for control-transfer tools such as `team.Transfer`: the agent commits all tool results and tool-owned entries first, then ends the current turn so a router can hand later input to another agent. Ordinary tools must not set it; existing tool implementations are source-compatible and require no migration.

## v0.5.0: durable core rewrite (breaking)

v0.5.0 removes the legacy `kernel`, `kernel/checkpoint`, `agentkit`, `graph` and `internal/migrate` APIs. There is no compatibility facade at the old import paths.

Use the new layers instead:

| Removed | Replacement |
|---|---|
| `kernel` state graphs | deterministic durable functions with `durable.Run`, `durable.Step`, `durable.Await`, `durable.Effect` and `durable.Go`; declarative state machines with `flow` |
| `kernel/checkpoint` savers | thread-log stores such as `log.NewMemory` and `log.NewSQL` |
| `agentkit.New` | `agent.New` with `agent.Config` |
| `agentkit` middleware hooks | onion middleware `agent.ModelWrapper`, `agent.ToolWrapper` and `agent.InputProcessor` |
| `agentkit.HumanInTheLoop` | `agent.RequireApproval` or `deep.HumanInTheLoop` |
| `agentkit/agenthttp`, `agentkit/evals`, `agentkit/multi` | removed for now; replacement surfaces are phase-2 work |
| `kernel/kvstore` | `kv.NewMemory` or `storekv.New` |
| `graph/kernelgraph` | `flow` |

Semantic guarantees are preserved: finished tool calls are memoized exactly once, outcome-unknown side effects pause for reconciliation, approvals and input waits are durable entries, and branches/forks remain in the append-only log.

Cached-input usage accounting is normalized across providers in v0.5.0: `Usage.InputTokens` is uncached input, while cached input appears only in `Usage.CacheReadTokens` / `CacheWriteTokens`. Code that needs total prompt input should add those fields instead of treating `InputTokens` as the provider's total. Usage rollups normalize legacy OpenAI-compatible log entries (which predate the provider field and already included cache reads in `InputTokens`) on a best-effort basis.

## Data migration

Old kernel checkpoints and old agentkit in-flight scheduler records are not converted. Their logs remain readable as audit data with the last v0.4.x binaries, but v0.5.0 agents cannot continue those executions; start replacement durable threads instead. SQL long-term memory data does not need migration: the table name remains `kernel_store` for compatibility with deployed databases. The remaining SQL lease/KV contract is `store.KVStore`/`store.KVTx`; checkpoint methods and the old `KernelStore`/`KernelTx` names are removed. JSONL logs written as format v2 are not readable by older binaries.

## Earlier migrations

Package `kernel/kvstore` moved to `kv`; use `kv.Store`, `kv.NewMemory`, `kv.Index`, `kv.Query` and the contract suite in `kvtest`. SQL-backed storage is constructed with `storekv.New`.

Package `session` was renamed to `log`; rewrite `session.` qualifiers as `log.` and `sessiontest.` as `logtest.`. SQL table names, entry types and payloads are unchanged.

The new agent core is `agent.New`. Durable execution primitives are `durable.Run`, `durable.StepEntries`, `durable.Await`, `durable.Resume`, `durable.Effect`, `durable.Reconcile` and `durable.Child`. Declarative deep agents use `deep.NewConfig`, `deep.OpenConfig` and `deep.OpenWithConfig`; legacy `deep.New` and `deep.Open` remain compatibility constructors during the 0.5 series.

Model adapters are opened with `provider.Open` or scripted offline with `fake.Script`; storage backends implement `store.Store`; unified tracing is `x/tracing/otel` (legacy middleware `otel.Exporter.Middleware` remains for compatibility); MCP exposure uses `mcpserver.AgentTool`.
