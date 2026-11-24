# `deep` Middleware Stack Reference

Every agent built with `deep.New` or `deep.Open` compiles a fixed, predictable middleware stack on top of `agentkit`. Knowing the exact order, default thresholds, channels, and tools makes it straightforward to tune, replace, or remove built-in behaviors without guessing what the model sees.

You can also inspect the live middleware stack of any constructed `agentkit.Agent` or `deep.Agent` at runtime with `a.Chain()` (returns `agentkit.ChainInfo`: ordered names, hooks, tools, fail modes, restrictions, digest, and lint warnings).

Every Go identifier in this reference is verified against the source by `internal/doccheck`.

## Assembly Order

`deep` assembles its stack in three stages (`core` → user middleware & harness profile → `tail`). Passing a middleware whose `Name()` matches an existing entry replaces that entry **in place**; new names append after `core` and before `tail`.

```text
1. Core stack
   todo_list → filesystem → [subagents] → [truncate_args → summarization → compact_tool] → [async_subagents] → [interpreter]
2. User middleware (`deep.WithMiddleware`) & harness profile (`deep.RegisterProfile` / `deep.WithProfiles`)
   - Same `Name()` replaces an entry in place; new names append here.
   - `deep.WithoutMiddleware` and `Profile.ExcludedMiddleware` drop entries (never `filesystem`).
3. Tail stack
   [skills] → [memory_tools] → prompt_caching → [memory] → [human_in_the_loop] → unsupported_content → model_refusal
```

For `agentkit` hook execution order:
- `BeforeAgent` and `BeforeModel` run **top to bottom** (from `todo_list` toward `model_refusal`).
- `WrapModelCall` and `WrapToolCall` wrap **outside in** (earlier entries are outer wrappers).
- `AfterModel` and `AfterAgent` run in **reverse order**.

## Built-In Middleware Table

| # | Name (constant / string) | Enabled when | Hooks / Providers | Tools added | Channels | Default behavior & thresholds | How to configure / disable |
|---|---|---|---|---|---|---|---|
| 1 | `deep.NameTodoList` (`"todo_list"`) | Always | `Tools`, `SystemPrompt`, `Channels`, `WrapToolCall` | `todo_write` | `deep.Todos` | Keeps the plan in `deep.Todos`. To preserve provider prompt caches, the plan is **not** injected into the system prompt while the latest successful `todo_write` call is still visible in the unfolded conversation; it is injected only after summarization folds that call away. | `deep.WithoutMiddleware(deep.NameTodoList)` or replace by name via `deep.WithMiddleware` |
| 2 | `deep.NameFilesystem` (`"filesystem"`) | Always (cannot be removed) | `Tools`, `SystemPrompt`, `Channels`, `WrapToolCall` (+ `BeforeModel`, `WrapModelCall` when binary offload is on) | `ls`, `read_file`, `write_file`, `edit_file`, `delete`, `glob`, `grep`, optional `execute` / `apply_patch` | `deep.Files` | Default backend is `deep.StateBackend` (in-state). Tool results over **20,000 tokens** (`FilesystemConfig.OffloadTokens`, `< 0` disables) are offloaded to `/large_tool_results/` with a preview. With `deep.WithBinaryOffload`, media ≥ 1 KiB offloads to `/blobs/<sha256>`. Parallel writes to the same path in one assistant turn are rejected. | `deep.WithBackend`, `deep.WithPermissions`, `deep.WithFileTools`, `deep.WithFileToolDialect`, `deep.WithFilesystem`, `deep.WithBinaryOffload` |
| 3 | `deep.NameSubAgents` (`"subagents"`) | Default (`general-purpose` enabled) or `deep.WithSubAgents` | `Tools`, `SystemPrompt` | `task` | — | Runs each child in thread `<thread>/task/<call_id>` (continued on replay/resume, never restarted). Independent `task` calls in one turn run concurrently. Supports `fork` (recent transcript tail ≤ 32 KiB) and `response_schema` (up to 2 validation retries). Child approvals bubble up as nested interrupts. | `deep.WithSubAgents`, `deep.WithoutGeneralPurpose`, `deep.WithSubAgentRunner`, or `deep.WithoutMiddleware(deep.NameSubAgents)` |
| 4 | `"truncate_args"` (`prebuilt.TruncateArgs`) | Default (unless `deep.WithoutSummarization`) | `WrapModelCall` | — | — | Request-only compression: once estimated tokens exceed **50% of the model context window** (`TriggerFraction: 0.5`), string arguments longer than **2,000 chars** in older `write_file` / `edit_file` calls (outside the most recent 6 messages) are clipped to a pointer note because the full content lives in the file backend. | Replace by name `"truncate_args"`, or `deep.WithoutSummarization` / `deep.WithoutMiddleware("truncate_args")` |
| 5 | `deep.NameSummarization` (`"summarization"`, `prebuilt.Summarization`) | Default (unless `deep.WithoutSummarization`) | `WrapModelCall`, `Channels` | — | `summarization` | Request-only fold stored in channel `summarization`. Triggers at **85% of the context window** (minus `MaxOutputTokens` and a 5% margin), or immediately on `schema.CodeContextOverflow`. Keeps the recent **10%** of the trigger budget (at least **6 messages**, aligned on turn boundaries). Archives folded transcripts to `/conversation_history/<n>-<msg>.md` in the file backend. Token estimates are calibrated against actual provider usage (`[0.8, 1.25]`). | `deep.WithSummarization(deep.SummarizationConfig{...})`, `deep.WithoutSummarization`, or replace by name `deep.NameSummarization` |
| 6 | `"compact_tool"` (`prebuilt.CompactTool`) | Default (unless `deep.WithoutSummarization`) | `Tools`, `WrapToolCall` | `compact_conversation` | `summarization` (shared) | Lets the agent proactively fold completed work up to the message before its own call using the shared `summarization` channel. | `deep.WithoutSummarization` or `deep.WithoutMiddleware("compact_tool")` |
| 7 | `deep.NameAsyncSubAgents` (`"async_subagents"`) | `deep.WithAsyncSubAgents` or `deep.WithRemoteSubAgents` | `BeforeAgent`, `Tools`, `SystemPrompt`, `Channels` | `start_async_task`, `check_async_task`, `update_async_task`, `cancel_async_task`, `list_async_tasks` | `async_tasks`, `async_remote`, `async_notified` | Runs background sub-agents (up to 16 concurrent by default, configurable via `deep.WithMaxRunningTasks`). Completed tasks are injected as a `[background task update]` user message at the start of the next turn. | `deep.WithAsyncSubAgents`, `deep.WithRemoteSubAgents`, `deep.WithWake`, `deep.WithMaxRunningTasks` |
| 8 | `deep.NameInterpreter` (`"interpreter"`) | `deep.WithInterpreter` (opt-in sub-module `deep/interpreter`) | `Tools`, `SystemPrompt`, `Channels` | `eval` | `interpreter_state` | Runs JavaScript in a sandboxed QuickJS/WASM runtime (`interpreter.New`). `tools.<camel>(args)` bridges through `agentkit.CallTool` (journaled, approval-aware); `task(...)` batches concurrent sub-agent calls. `state` persists per thread (≤ 64 KiB). | `deep.WithInterpreter(interpreter.New(interpreter.Config{...}))` |
| 9 | `"harness_profile"` | When a matching `deep.Profile` sets suffix, tool overrides, exclusions, or settings | `WrapModelCall` | — | — | Merges provider-level then model-level profile rules (`deep.RegisterProfile` / `deep.WithProfiles`): applies `PromptSuffix`, tool description overrides, `ExcludedTools`, and default `ProfileSettings`. | `deep.WithProfiles(deep.NewProfiles())` for an isolated/empty registry |
| 10 | `deep.NameSkills` (`"skills"`) | `deep.WithSkills` | `Tools`, `WrapModelCall`, `WrapToolCall`, `Channels` | `skill` (+ configured skill tools) | `deep.PinnedSkills` | Lists available `*/SKILL.md` skills in the prompt and loads full instructions on demand via `skill`. Tools listed in a skill's `include_tools` are withheld until that skill is read or pinned (`deep.PromptWithSkills`). | `deep.WithSkills`, `deep.WithSkillTools`, `deep.WithSkillToolResolver` |
| 11 | `"prompt_caching"` (`prebuilt.PromptCaching`) | Always | `WrapModelCall` | — | — | Sets request option `"anthropic.cache": "5m"`. Providers without prompt caching ignore it. | Replace by name `"prompt_caching"` (e.g. `prebuilt.PromptCaching("1h")` or `"off"`) |
| 12 | `deep.NameMemory` (`"memory"`) | `deep.WithMemory` | `WrapModelCall` | — | — | Reads configured `AGENTS.md`-style paths from the file backend (falling back to local disk) on every model call and appends them in `<agent_memory>` blocks. Missing files are skipped. | `deep.WithMemory("AGENTS.md", ...)` (for cross-thread structured memory tools, add `deep.LongTermMemory` via `deep.WithMiddleware`) |
| 13 | `"human_in_the_loop"` (`agentkit.HumanInTheLoop`) | `deep.WithInterruptOn` or `deep.WithInterruptConfig` | `WrapToolCall` | — | — | Pauses matching tools (exact name or `path.Match` glob) with keyed `kernel.InterruptFor` (`hitl:<call_id>`). Supports `Approve`, `Edit`, `Reject`, and opt-in `Respond` decisions. Also inherited by sub-agents unless overridden via `SubAgent.InterruptOn`. | `deep.WithInterruptOn`, `deep.WithInterruptConfig` |
| 14 | `"unsupported_content"` (`prebuilt.UnsupportedContent`) | Always | `WrapModelCall` | — | — | Replaces image, PDF, audio, or video blocks with omission notes in the outgoing request if `model.Capabilities` does not accept them. Stored thread history retains the original blocks. | Replace by name `"unsupported_content"` |
| 15 | `"model_refusal"` (`prebuilt.ModelRefusal`) | Always | `WrapModelCall` | — | — | Configured with `keepAnswer = true`: when the model stops with `schema.StopRefusal`, ends the run cleanly and returns the refusal text as the answer. Replace with `prebuilt.ModelRefusal(false)` before `agentkit.ModelFallback` if you want refusals to trigger a fallback model. | Replace by name `"model_refusal"` |

## Sub-Agent Default Stack

Declarative sub-agents configured with `deep.WithSubAgents` (without a prebuilt `SubAgent.Agent` or `SubAgent.Run`) build a leaner stack sharing the parent's checkpointer and `kvstore`:

```text
todo_list → filesystem (parent or SubAgent.Permissions) → summarization → [SubAgent.Middleware...] → [human_in_the_loop (parent or SubAgent.InterruptOn)] → [harness_profile (for the sub-agent's own model)]
```

Sub-agents do **not** recursively receive `subagents` unless you explicitly pass one in `SubAgent.Middleware`.

## Runtime Introspection Example

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5",
	deep.WithInterruptOn("deploy"),
)
if err != nil {
	log.Fatal(err)
}
defer a.Close()

info := a.Chain()
fmt.Println("chain digest:", info.Digest)
for i, e := range info.Entries {
	fmt.Printf("%2d. %-20s hooks=%v tools=%v\n", i+1, e.Name, e.Hooks, e.Tools)
}
```

Use `a.Mermaid()` alongside `a.Chain()` to see how node hooks (`BeforeAgent`, `BeforeModel`, `AfterModel`, `AfterAgent`) compile into the underlying `kernel` graph.
