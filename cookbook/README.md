# Cookbook

Runnable examples of threads3 (part of the [Documentation Index](../docs/README.md)). Every example runs **offline by default** using `integrations/model/fake`; pass `-live` with a provider API key environment variable (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, or `OPENROUTER_API_KEY`) to hit a real model.

```sh
go run ./cookbook/01-deep-agent          # offline (fake model)
go run ./cookbook/01-deep-agent -live    # real provider
```

## Core Library (`deep` → `agentkit` → `kernel`)

| Example | Layer | What it shows |
|---|---|---|
| [`01-deep-agent`](01-deep-agent) | `deep` | One-call deep agent: planning, files, streaming (`EventToolResult` / `EventText`) |
| [`02-kernel-graph`](02-kernel-graph) | `kernel` | Typed `StateGraph[S]`, reducer tags, parallel `Send` fan-out, human-in-the-loop `Interrupt`, checkpoints |
| [`04-custom-model`](04-custom-model) | `model` | Your own provider with `model.FromFunc` (a per-request router), checked by `model/modeltest` |
| [`05-custom-backend`](05-custom-backend) | `backend` + `deep` | Your own file backend (a versioned store) for the file tools, checked by `backend/backendtest` |
| [`06-http-sse`](06-http-sse) | `agentkit/agenthttp` | Serving any agent over HTTP+SSE with bearer auth, rate limiting, concurrency cap, and CORS |
| [`07-mcp-server`](07-mcp-server) | `mcp/mcpserver` | Exposing Go tools and agents (`AgentTool`) as a stdlib MCP server over Streamable HTTP |
| [`08-multi-agent`](08-multi-agent) | `agentkit/multi` | Sticky-handoff `NewSwarm` specialists and concurrent `ParallelEnsemble` synthesis |
| [`09-evals-rag`](09-evals-rag) | `rag` + `agentkit/evals` | Hybrid BM25+RRF document retrieval paired with the concurrent `evals.Runner` |
| [`10-production-agent`](10-production-agent) | `deep` + `agentkit/prebuilt` | End-to-end production template: multitask, fallback, cost budget, `a.Chain()`, HITL approval, and `KindOutcomeUnknown` crash reconciliation |
| [`11-session-log`](11-session-log) | `deep` + `session` | The session log difference: restart-proof continuity, branching a live conversation (`session.Fork`), and auditing exactly what the model saw |
| [`12-extensions`](12-extensions) | `ext` + `deep` | An agent assembled from a YAML profile of extensions: layered patches by row id, a tool-seam guard, an audit trail with a host command, live reversible unload |

Runnable GoDoc examples also live in `deep/example_test.go`, `deep/interpreter/example_test.go`, `agentkit/example_test.go`, `agentkit/agenthttp/example_test.go`, `agentkit/evals/example_test.go`, `agentkit/multi/example_test.go`, `kernel/example_test.go`, `kernel/checkpoint/example_test.go`, `mcp/mcpserver/example_test.go`, `rag/example_test.go`, `model/stream_test.go`, `tool/simple_test.go`, and `integrations/model/fake/script_test.go`.

Engine / host runtime examples (Track 2 & Track 3: `local`, `engine`, `server`, `serve`, `govern`, `graph`) live in the companion `github.com/threads3/runtime` module (`cookbook/`).
