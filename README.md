# threads3 — durable agents in Go

[![Go Reference](https://pkg.go.dev/badge/github.com/threads3/threads3.svg)](https://pkg.go.dev/github.com/threads3/threads3) [![CI](https://github.com/threads3/threads3/actions/workflows/ci.yml/badge.svg)](https://github.com/threads3/threads3/actions/workflows/ci.yml) [![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

threads3 is a Go framework for durable AI agents. Threads persist as append-only logs: crashes resume where work stopped, finished tools never run twice, human approvals are durable, and retries or steering branch instead of overwriting history.

```go
a, err := deep.Open("anthropic:claude-sonnet-4-5", deep.WithTools(search))
if err != nil { log.Fatal(err) }
defer a.Close()
answer, err := a.Run(ctx, "Research Go 1.26 and write a summary to /summary.md")
```

- **Layers:** `log` (append-only thread log) → `durable` (deterministic replay) → `agent` (tool-calling loop and onion middleware) → `deep`; `team` composes agents (batteries-included agent). `flow` covers declarative state machines; `ext` is cross-cutting.
- **Go all the way:** generics, `iter.Seq2` streaming, struct tags for tool schemas, goroutine pipelines with backpressure, context cancellation, and `os.Root`-confined file access.
- **No SDK lock-in:** Anthropic, Gemini and OpenAI-compatible providers over `net/http`; keys come from environment variables or `provider.OpenWith`.

> Status: pre-1.0. See the [Documentation Index](docs/README.md): [Choosing a layer, store and deployment](docs/choosing.md), [Developer guides](docs/guides.md), [Tracing](docs/tracing.md), [`deep` middleware reference](docs/deep-middleware.md), [Migration guide](docs/migration.md), [Cookbook](cookbook/README.md), [Benchmarks](tools/bench/README.md).

## Install

```sh
go get github.com/threads3/threads3@latest     # Go 1.26+
```

Optional heavy integrations and database drivers live in independent sub-modules: `integrations/store/sqlite`, `integrations/store/postgres`, `integrations/store/mysql`, `deep/interpreter`, `rag/pdf`, `integrations/otel/otelsdk`, `integrations/sandbox/modal`, and the vector database adapters under `x/rag/indexer`. See [the component compatibility table](COMPATIBILITY.md).

## `deep`: a complete agent in one call

`deep.New` gives the model planning, filesystem tools, sub-agents, summarization, skills, memory and human approval. Use `deep.WithInterruptOn` for approval rules, `deep.WithBackend` for file backends, `deep.WithSubAgents` for delegates and `deep.Output` for structured answers. See [the middleware reference](docs/deep-middleware.md).

## `agent`: durable agents and middleware

`agent.New` accepts `agent.Config` with a model, tools and onion middleware. `agent.RequireApproval` pauses tool calls durably; `agent.RuntimeOf` exposes thread metadata to middleware; streaming uses `Agent.Stream`.

## `team`: multi-agent workflows and typed tasks

`team.AgentTool` delegates to isolated child threads; `team.Transfer` plus `team.Router` implements same-thread handoffs with deterministic history rewriting. Durable helpers cover sequential, parallel, loop, supervisor and plan/execute patterns, while `team.Task[T]` adds typed outputs and guardrail retries. See [Multi-agent teams and typed tasks](docs/team.md).

## Unified scoped memory

`memory.Unified` stores facts, preferences, episodes and procedures in hierarchical `kv` scopes. Recall sees only the selected scope and its ancestors, combines semantic rank with recency, importance and use count, and can run durable maintenance that deduplicates entries, marks conflicts and distills reusable procedures for a host-controlled skill catalog. `memory.Tools` exposes the tools to agents; `memory.Inject` or `memory.InjectTransform` adds relevant memories to model context. Legacy per-kind memory tools remain available as `memory.AccessTools`.

## Versioned assets and rollout routing

`assets` versions prompts, skills, agent definitions, profiles, datasets and tool descriptions in a dedicated git repository or SQL, with sha256 digest pinning, mutable labels and deterministic tenant/user percentage routing. `deep.WithAssetRefs` records the exact refs on every successful model response so outputs remain traceable to the asset versions that produced them.

## Evaluation and regression

`evals` runs JSONL datasets against agents or arbitrary targets with deterministic scorers, repeated concurrent experiments, regression comparison, offline model replay, tool stubs, simulated users and CI gates. See [Evaluation and regression](docs/evals.md).

## Self-improvement

`improve` collects explicit feedback and failure signals, attributes them to versioned assets, proposes structured patches with four built-in optimizers, evaluates candidates against a baseline and publishes only gate-passing immutable asset versions. `threads3 improve`/`train` provide the CLI workflow and rollback. See [Self-improvement and asset rollout](docs/improve.md).

## `durable` and `flow`: custom workflows

Use `durable.Run` with `durable.Step`, `durable.Await`, `durable.Effect` and `durable.Go` for deterministic replayed Go workflows. Use `flow` when a serializable declarative state machine is a better fit.

Try the offline cookbook examples:

```sh
go run ./cookbook/01-deep-agent
go run ./cookbook/07-mcp-server
go run ./cookbook/12-extensions
go run ./cookbook/13-team
```
