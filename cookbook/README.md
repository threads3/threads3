# Cookbook

Runnable examples of threads3 (part of the [Documentation Index](../docs/README.md)). Every example runs **offline by default** using `integrations/model/fake`; pass `-live` with a provider API key environment variable (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, or `OPENROUTER_API_KEY`) to hit a real model.

```sh
go run ./cookbook/01-deep-agent          # offline (fake model)
go run ./cookbook/01-deep-agent -live    # real provider
```

## Core Library (`deep` → `agent` → `durable` → `log`)

| Example | Layer | What it shows |
|---|---|---|
| [`01-deep-agent`](01-deep-agent) | `deep` | One-call deep agent: planning, files, streaming (`EventToolResult` / `EventText`) |
| [`04-custom-model`](04-custom-model) | `model` | Your own provider with `model.FromFunc` (a per-request router), checked by `model/modeltest` |
| [`05-custom-backend`](05-custom-backend) | `backend` + `deep` | Your own file backend (a versioned store) for the file tools, checked by `backend/backendtest` |
| [`07-mcp-server`](07-mcp-server) | `mcp/mcpserver` | Exposing Go tools and agents (`AgentTool`) as a stdlib MCP server over Streamable HTTP |
| [`10-production-agent`](10-production-agent) | `deep` + `agent` | End-to-end production template: multitask, fallback, cost budget, `a.Chain()`, HITL approval, and outcome-unknown crash reconciliation |
| [`11-session-log`](11-session-log) | `deep` + `log` | The thread log difference: restart-proof continuity, branching a live conversation (`log.Fork`), and auditing exactly what the model saw |
| [`12-extensions`](12-extensions) | `ext` + `deep` | An agent assembled from a YAML profile of extensions: layered patches by row id, a tool-seam guard, an audit trail with a host command, live reversible unload |
| [`13-team`](13-team) | `team` + `durable` | Ensemble (`Parallel` + merge) and swarm-style same-thread `Transfer` routing |

Runnable GoDoc examples also live in `deep/example_test.go`, `deep/interpreter/example_test.go`, `mcp/mcpserver/example_test.go`, `rag/example_test.go`, `model/stream_test.go`, `tool/simple_test.go`, and `integrations/model/fake/script_test.go`.

These examples embed the framework directly. For an HTTP service, see the [REST/SSE example](../docs/guides.md#5-serving-agents-over-rest-and-sse) using the optional `x/serve` layer.
