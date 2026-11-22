# 26 — Hybrid Workflow

A durable graph workflow mixing fixed steps with an autonomous agent.

```
normalize(compute) → research(agent) → judge(model+schema)
                          ↑                │ verdict.pass=false
                          └────────────────┘
                          verdict.pass=true → END
```

- the `compute` node normalizes the input with a registered deterministic function;
- the `agent` node researches autonomously as a child run (`MaxVisits=3` bounds the loop);
- the `model` node answers once with JSON, validated against a schema and retried once on failure;
- the conditional edge ends when `verdict.pass` is true, else goes back to research.

```sh
go run .           # fake model: rehearses the "rejected → rework → approved" loop
go run . -live     # OpenRouter (needs OPENROUTER_API_KEY or OPENAI_API_KEY)
```

Notes: graphs and autonomous agents share one runtime — the same events, approvals,
budgets, cancellation and crash recovery; state merges by reducer, `{{key}}` templates render prompts;
`RunView.Graph` exposes the state, the frontier and the graph_steps recorded for every step.
