# `deep` Middleware Stack Reference

Every agent built with `deep.New` or `deep.Open` compiles a fixed, predictable middleware stack on top of the durable `agent` core. Middleware uses the onion interfaces `WrapModel` and `WrapTool`; wrappers must be deterministic across replay and must pass copies rather than editing requests or calls in place.

You can inspect the stack of a constructed agent with `a.Chain()`. It returns the ordered middleware names.

Every Go identifier in this reference is verified against the source by `internal/doccheck`.

## Assembly Order

`deep` assembles its stack in three stages (`core` → user middleware & harness profile → `tail`). Passing a middleware whose `Name()` matches an existing entry replaces that entry **in place**; new names append after `core` and before `tail`.

```text
1. Core stack
   [human_in_the_loop] → todo_list → filesystem → [subagents] → [compact_tool] → [async_subagents] → [interpreter]
2. User middleware (`deep.WithMiddleware`) & harness profile (`deep.RegisterProfile` / `deep.WithProfiles`)
   - Same `Name()` replaces an entry in place; new names append here.
   - `deep.WithoutMiddleware` and `Profile.ExcludedMiddleware` drop entries (never `filesystem`).
3. Tail stack
   [skills] → [memory_tools] → [memory] → unsupported_content → context_pipeline → model_refusal
```

`human_in_the_loop` is placed first when configured so an edited call is rechecked by the inner filesystem permission gate. For `agent` middleware execution order, earlier entries are outer wrappers: their `WrapModel`/`WrapTool` code runs before later entries on the way in and after them on the way out. Durable operations performed by a wrapper (`durable.Await`, `durable.Step`, `durable.Effect`) are part of replay.

## Built-In Middleware Table

| # | Name | Enabled when | Tools added | State / behavior | How to configure or disable |
|---|---|---|---|---|---|
| 1 | `"human_in_the_loop"` | `deep.WithInterruptOn` or `deep.WithInterruptConfig` | — | Pauses matching tools with a durable approval wait. Supports `deep.Approve`, `deep.Edit`, `deep.Reject`, and opt-in `deep.Respond`. Edited results carry the exact effective input; respond results carry `deep.RespondResultSource` so audits do not confuse operator-supplied text with real execution. Sub-agents inherit rules unless overridden. | `deep.WithInterruptOn`, `deep.WithInterruptConfig`, `deep.HumanInTheLoop` |
| 2 | `deep.NameTodoList` (`"todo_list"`) | Always | `todo_write` | Keeps the plan in `deep.Todos` log state. The plan is not repeated in the system prompt while its successful `todo_write` call is still visible, preserving provider prompt-cache stability. | `deep.WithoutMiddleware(deep.NameTodoList)` or replace by name |
| 3 | `deep.NameFilesystem` (`"filesystem"`) | Always; cannot be removed | `ls`, `read_file`, `write_file`, `edit_file`, `delete`, `glob`, `grep`, optional `execute` / `apply_patch` | Default backend is `deep.StateBackend`, whose ordered file deltas are log entries. `apply_patch` validates from one snapshot and compensates backend write/delete failures in reverse order; failed compensation is reported rather than hidden. Large results offload under `/large_tool_results/`; binary input media can offload under `/blobs/<sha256>` inside the memoized input step. File approvals are durable waits. | `deep.WithBackend`, `deep.WithPermissions`, `deep.WithFileTools`, `deep.WithFileToolDialect`, `deep.WithFilesystem`, `deep.WithBinaryOffload` |
| 4 | `deep.NameSubAgents` (`"subagents"`) | Default (`general-purpose`) or `deep.WithSubAgents` | `task` | Runs each child on thread `<thread>/task/<call_id>`, continued on replay/resume rather than restarted. Independent calls in one turn run concurrently. Supports `fork` and `response_schema`; child approvals bubble up as nested approval requests. | `deep.WithSubAgents`, `deep.WithoutGeneralPurpose`, `deep.WithSubAgentRunner`, or replace by name |
| 5 | `"compact_tool"` | Default unless `deep.WithoutSummarization` | `compact_conversation` | Lets the agent deliberately compact completed work at a natural break by writing a durable compaction entry. | `deep.CompactTool`, `deep.WithoutSummarization`, or replace by name |
| 6 | `deep.NameAsyncSubAgents` (`"async_subagents"`) | `deep.WithAsyncSubAgents` or `deep.WithRemoteSubAgents` | `start_async_task`, `check_async_task`, `update_async_task`, `cancel_async_task`, `list_async_tasks` | Runs background sub-agents (up to 16 concurrent by default). Completion notices are injected as `[background task update]` user messages. | `deep.WithAsyncSubAgents`, `deep.WithRemoteSubAgents`, `deep.WithWake`, `deep.WithMaxRunningTasks` |
| 7 | `deep.NameInterpreter` (`"interpreter"`) | `deep.WithInterpreter` (sub-module `deep/interpreter`) | `eval` | Runs JavaScript in sandboxed QuickJS/WASM. `tools.<camel>(args)` re-enters the same agent middleware chain through `agent.CallTool`, including approvals; nested calls are durable child operations and completed calls are not repeated during replay. `state` persists in log entries. | `deep.WithInterpreter(interpreter.New(interpreter.Config{...}))` |
| 8 | `"harness_profile"` | When a matching `deep.Profile` has request-side settings | — | Applies `PromptSuffix`, tool description overrides, excluded tools and default `ProfileSettings` to a copy of each model request. | `deep.RegisterProfile`, `deep.WithProfiles` |
| 9 | `deep.NameSkills` (`"skills"`) | `deep.WithSkills` | `skill` (+ configured skill tools) | Lists `*/SKILL.md` skills and loads instructions on demand. Tools named by `include_tools` are withheld until the skill is read or pinned. | `deep.WithSkills`, `deep.WithSkillTools`, `deep.WithSkillToolResolver` |
| 10 | `deep.NameMemory` (`"memory"`) | `deep.WithMemory` | — | Reads configured `AGENTS.md`-style memory files and appends them to the prompt. Missing files are skipped. | `deep.WithMemory("AGENTS.md", ...)`; structured memory uses `deep.LongTermMemory` |
| 11 | `"unsupported_content"` | Always | — | Replaces media blocks the selected model cannot accept with omission notes in the outgoing request, recursively inside nested blocks. Stored history keeps the original blocks. | Replace by name |
| 12 | `"context_pipeline"` | Always | — | Runs the explicit `agent/contextplan` transforms in order: offload old large results, truncate write/edit arguments, clear very old tool results, summarize at about 85% of the window, fit the remaining budget, and lay out cache-stable prefixes. Compaction still writes durable `log.Compaction` entries atomically with the assistant reply; folded messages can be archived under `/conversation_history/`. Each successful model call writes an `agent.context_plan` entry with token accounting and transform decisions. | `deep.WithSummarization(deep.SummarizationConfig{...})`, `deep.WithoutSummarization`, `deep.Config.Context.PromptCaching`, or replace the whole pipeline by name |
| 13 | `"model_refusal"` | Always | — | Treats `schema.StopRefusal` as the final answer rather than an error. | Replace by name |

## Conditional policy approvals

An operator can review revision 7 and approve a change that sits in the queue while another person writes revision 8. Register a read-only check for each tool that supports this workflow. For example, given a host function `currentRevision(ctx, call.Input)` that returns the target's current revision and an error, configure the policy middleware like this.

```go
checks := map[string]deep.ApprovalCheck{
    "update_document": func(ctx context.Context, call tool.Call, condition json.RawMessage) error {
        var expected string
        if json.Unmarshal(condition, &expected) != nil || expected == "" {
            return errors.New("a document revision is required")
        }
        actual, err := currentRevision(ctx, call.Input)
        if err != nil || expected != actual {
            return errors.New("read the latest document and request a new review")
        }
        return nil
    },
}
mw := deep.Policy(deep.PolicyConfig{Policy: rules, ApprovalChecks: checks})
```

Hosts using `x/code` can set `code.Config.ApprovalChecks` directly. For a paused policy call, check the advertised `ApprovalRequest.Allowed` list before sending `{"type":"approve_if","condition":"7"}`. Use `edit_if` with replacement `args` to change the proposal. Bind a condition to the final target as well as its revision when revisions are scoped to one resource. A condition is durable JSON, so keep credentials out of it. Return errors safe to share with the model.

The check runs inside tool execution with the final input after validation and secret substitution. A failed check records an error result and skips the underlying tool. Recorded outcomes replay without consulting live state. Checks should tolerate retries. For atomic updates, the tool must also enforce the expected revision at storage commit time.

This opt-in only extends policy prompts. Automatic calls, `approve`, `edit` and `deep.WithInterruptOn` retain their existing behavior. Use policy rules to require approval. Keep each tool's check installed across workers and for the lifetime of threads that use it. Threads that predate a check keep their existing prompts, including pending approvals.

## Sub-Agent Default Stack

Declarative sub-agents configured with `deep.WithSubAgents` build a leaner stack sharing the parent's thread-log store and long-term `kv` store:

```text
[read_only_subagent (SubAgent.ReadOnly)] → [human_in_the_loop (parent or SubAgent.InterruptOn)] → todo_list → filesystem (parent or SubAgent.Permissions) → context_pipeline → [SubAgent.Middleware...] → [harness_profile (for the sub-agent's own model)]
```

Sub-agents do **not** recursively receive the `task` capability unless one is explicitly included in `SubAgent.Middleware`.

`SubAgent.ResponseSchema` registers a host-owned structured report contract for synchronous delegation. The parent model does not need to copy the schema into `task.response_schema`; the child prompt receives it, the registered schema wins over any weaker model-supplied schema, malformed child answers receive the ordinary correction retry, and the parent receives canonical JSON. Serializable `agent.SubAgent` values expose the same field for `deep/host`. The contract is intentionally synchronous-only: `WithAsyncSubAgents` rejects a declared response schema rather than silently ignoring it.

`SubAgent.ReadOnly` is a hard restriction for declarative sub-agents, not an approval mode. The filesystem allowlist is intersected with `ls`, `read_file`, `glob` and `grep`; explicitly supplied or inherited tools whose declared effect is not read-only are removed; write permission rules are prepended as defense in depth; and the outer `read_only_subagent` middleware rejects any remaining mutating or executable call before approval middleware can ask. Framework bookkeeping artifacts (large results, compaction archives and blobs) are routed to thread state rather than written into the workspace. Those artifact mounts preserve optional workspace-backend capabilities such as windowed reads and native remote grep for ordinary workspace paths. Binary offload rooted at `/` cannot be represented as a separate artifact namespace and is rejected as a configuration error. Recursive `task` delegation is also denied because the dynamically selected child could be writable. This boundary uses tools' declared effects, so a custom tool that falsely labels a write as read-only is outside what the framework can detect. `ReadOnly` is rejected for opaque `SubAgent.Agent` and `SubAgent.Run` implementations because those own their own execution stack.

## Budgets, Usage Rollup, and Model Fallback

Register an observing model middleware after `deep.Budget(cfg)` to call `usage, ok := deep.BudgetUsageOf(ctx)` inside its model handler. The snapshot uses the same accounting as enforcement, including committed usage before compaction. It excludes the current call and any unfinished delegation. The snapshot is available during the tool-free wrap-up too. Outside the budget wrapper, `ok` is false. A new user input resets the counters. Token totals depend on reported usage and cost depends on the active price catalog. Applications can use this information to prioritize unfinished work or display progress. The framework adds no advisory messages by default.

`deep.Budget` enforces `deep.BudgetConfig` for one run, meaning the work since the latest non-tool-result user input. Framework-generated correction prompts do not count as user input; `agent.IsInternalUserMessage` identifies them so a structured-output retry cannot erase spend already accumulated in the same logical turn. Steering during an active turn does count as new input even though the runtime commits its user-message copy atomically with the next assistant reply; the budget recognizes the pending inbox copy already present in the request before deciding whether to force a wrap-up. Inside an agent model step it reads the durable branch exposed by `agent.RuntimeOf` rather than inferring usage only from the outgoing request. This distinction matters after `context_pipeline` compaction: folded messages disappear from the model-visible request, but their provider-reported usage was still spent and continues to count. `MaxTurns`, `MaxInputTokens`, `MaxOutputTokens`, `MaxDuration` and `MaxCostUSD` are independent limits; `Catalog` supplies the price card used by cost accounting and defaults to the embedded catalog. Cost enforcement is best-effort because a provider that omits usage, or a model without a price card, cannot be priced honestly.

Delegation is included in that accounting. When a synchronous `task` reaches a terminal report, the child thread's assistant-message usage and auxiliary `log.Usage` telemetry are copied into the parent through `agent.WriteEntries`, so the usage evidence commits atomically with the task result. Copied entries use kind `subagent`; `log.UsageData.Thread` records the child thread that originally consumed the usage. Response-schema retries copy only newly appended child entries, and `log.UsageData.CopiedFromThread` plus `log.UsageData.CopiedFromEntry` form the durable cursor that prevents a later scan of the same child from copying old usage again. Recursive sub-agent usage keeps the deepest originating thread in `Thread` while the copied-from pair preserves the immediate provenance hop. Hierarchical turn/token budgets therefore cannot be bypassed merely by moving work into a declarative sub-agent, while `x/code.ThreadUsage` can aggregate cost from the parent thread without opening every child thread.

`deep.ModelFallback` tries backup models only when the primary error is `model.Fallbackable` and no stream event has been emitted for that logical model call. `agent.ModelStreamStarted` exposes that boundary to middleware: once partial text or tool-call deltas have been published, transparently retrying elsewhere could duplicate user-visible output, so the original failure is preserved. Before the first stream event, failover is safe and the successful exchange is memoized by the durable model step. Fallback responses are normalized like primary responses: empty provider/model fields are filled from the fallback model's `model.Info`, and tool-use messages with an inconsistent stop reason are rejected. Fallback usage therefore remains attributed to the model that actually produced it in budgets, cost reports and request logs.

## Runtime Introspection Example

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5",
	deep.WithInterruptOn("deploy"),
)
if err != nil {
	log.Fatal(err)
}
defer a.Close()

for i, entry := range a.Chain().Entries {
	fmt.Printf("%2d. %s\n", i+1, entry.Name)
}
```

Use `a.Entries(ctx, thread)` for the immutable branch history and `a.View(ctx, thread)` for the model-visible projection. `deep.ThreadUIState` projects the todo list, file paths, pending approvals, asynchronous tasks and message count for user interfaces.


## Context Pipeline Notes

The standalone middleware constructors `deep.TruncateArgs` and `deep.Summarization` remain available for custom stacks. In the default stack their behavior is consolidated into `context_pipeline`; pass a middleware named `context_pipeline` to replace the whole pipeline, or use the extension event `compaction/summarize` to replace only summary generation. `agent/contextplan` exposes the individual transforms for building a custom pipeline.
