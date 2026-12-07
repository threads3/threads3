# Multi-agent teams and typed tasks

`team` is the durable composition layer above `agent`. It provides two delegation styles, workflow helpers, and typed tasks with guardrails.

## Delegation primitives

- `team.AgentTool(name, description, child)` exposes an agent as a tool. The child runs on an isolated deterministic thread. Delegation inputs are keyed, so a crash-safe retry does not duplicate a logical child turn. If the child pauses inside a durable agent run, the parent execution also pauses with `team.PendingAgent`; the host resumes the child and then answers the parent wait. Outside a durable run, the tool result contains the child thread and pending approval keys.
- `team.Transfer(target, policy)` returns a control-transfer tool. It is same-thread only. The transfer and its history rewrite commit atomically with the tool result, and `team.Router` dispatches later input to the latest target. Cross-thread delegation belongs in `AgentTool`.

History policies are `FullHistory`, `SummaryHistory`, `LastNHistory`, and `CustomHistory`. `LastNHistory` counts complete user-initiated rounds and always preserves the transfer exchange so providers never see orphaned tool pairs. Custom policies must be deterministic because they execute inside a durable tool outcome.

```go
router, err := team.NewRouter("triage", map[string]*agent.Agent{
    "triage": triage,
    "specialist": specialist,
})
res, err := router.Run(ctx, "help me")
res, err = router.Invoke(ctx, res.Thread, agent.Prompt("continue"))
```

## Durable workflows

`team.Workflow` is a `func(durable.Ctx, string) (team.Result, error)` and runs inside `durable.Run`:

```go
run, err := durable.Run(ctx, store, "pipeline", func(c durable.Ctx) (team.Result, error) {
    return team.Sequential("pipeline", researcher, writer)(c, input)
})
```

Available helpers are `Sequential`, `Parallel`, `Loop`, `Supervisor`, and `PlanExecute`. When a delegated agent itself pauses for approval or reconciliation, the workflow pauses on a `PendingAgent` wait instead of advancing with a partial answer; resolve the child thread, answer the workflow wait, and rerun the workflow thread. Go's type system cannot express the design sketch `Parallel(name, agents..., team.Merge(fn))` after a variadic argument, so the actual signature takes the merge function as the second argument. `WorkerTools` builds the `AgentTool` set a supervisor agent should be configured with.

## Typed tasks and guardrails

`team.Task[T]` describes one typed unit of work. Its agent must already be configured with structured output compatible with `T`; `team.OutputSchema[T]()` derives the usual struct schema for `agent.OutputSpec`.

```go
type Answer struct { City string `json:"city"` }

a, _ := agent.New(agent.Config{
    Model: m,
    Output: &agent.OutputSpec{Schema: team.OutputSchema[Answer]()},
})
task := team.Task[Answer]{
    Description: "Answer the user's geography question.",
    Agent: a,
    Guardrails: []team.Guardrail[Answer]{
        team.MaxLength[Answer](200),
    },
}
out, err := team.Run(c, task, input)
```

`Run` executes dependencies in `Context` first, injects their outputs into the prompt, and retries failed validation with the error included (default: two retries). Built-ins are `JSONSchema`, `Regexp`, `MaxLength`, and `LLMJudge`. `team.Persona` formats CrewAI-style role/goal/backstory text without adding those fields to core types.
