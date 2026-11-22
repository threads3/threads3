# Cookbook

Runnable examples of threads3. Every example runs **offline by default** using `integrations/model/fake`; pass `-live` with a provider API key environment variable (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, or `OPENROUTER_API_KEY`) to hit a real model.

```sh
go run ./cookbook/00-deep-agent          # offline (fake model)
go run ./cookbook/00-deep-agent -live    # real provider
```

## Track 1 — Core Library (`deep` → `agentkit` → `kernel`)

Start here if you are embedding threads3 as a Go library:

| Example | Layer | What it shows |
|---|---|---|
| [`00-deep-agent`](00-deep-agent) | `deep` | One-call deep agent: planning, files, streaming (`EventToolResult` / `EventText`), SQLite persistence |
| [`29-kernel-graph`](29-kernel-graph) | `kernel` | Typed `StateGraph[S]`, reducer tags, parallel `Send` fan-out, human-in-the-loop `Interrupt`, checkpoints |
| [`30-inspector`](30-inspector) | `kernel/inspect` | Local debugger UI (graph topology, checkpoint timeline, state diffs, approvals, replay & fork) |
| [`32-custom-model`](32-custom-model) | `model` | Your own provider with `model.FromFunc` (a per-request router), checked by `model/modeltest` |
| [`33-custom-backend`](33-custom-backend) | `backend` + `deep` | Your own file backend (a versioned store) for the file tools, checked by `backend/backendtest` |

Runnable GoDoc examples also live in `deep/example_test.go`, `deep/interpreter/example_test.go`, `agentkit/example_test.go`, `kernel/example_test.go`, `model/stream_test.go`, `tool/simple_test.go`, and `integrations/model/fake/script_test.go`.

## Track 2 — Serving Code Agents in Production

| Example | Layer | What it shows |
|---|---|---|
| [`31-serve-code-agent`](31-serve-code-agent) | `serve` + `deep` | Serving a Go-built deep agent over HTTP+SSE (and A2A) with durability, approvals, and client SDK |
| [`10-embed-server`](10-embed-server) | `server` + `local` | Embedding the HTTP+SSE engine server into your own Go binary |

## Track 3 — Engine / Host Runtime (`local`, `engine`, `graph`, `govern`)

Examples targeting the full multi-tenant engine and declarative host features (used by the threads3 platform and coding app):

| Example | What it shows |
|---|---|
| [`01-minimal-agent`](01-minimal-agent) | Engine quickstart with `local.Open` |
| [`02-streaming`](02-streaming) | Streaming engine events (`Watch`) |
| [`03-typed-tool`](03-typed-tool) | Typed Go tools with auto-derived JSON Schema |
| [`04-custom-tool`](04-custom-tool) | Custom tool with manual schema |
| [`05-sub-agents`](05-sub-agents) | Delegating work to sub-agents |
| [`06-mcp-tools`](06-mcp-tools) | Connecting MCP servers and calling their tools |
| [`07-durable-resume`](07-durable-resume) | Crash recovery and resuming in-flight runs |
| [`08-approval`](08-approval) | Policy modes and human approval decisions |
| [`12-memory`](12-memory) | Persistent project & user memory tools |
| [`13-skills`](13-skills) | Progressive `SKILL.md` loading |
| [`15-middleware`](15-middleware) | Vertical capability middleware + declarative `govern` registration |
| [`26-hybrid-workflow`](26-hybrid-workflow) | Declarative JSON workflow combining compute, model, and agent nodes |
| [`27-graph-loop`](27-graph-loop) | Looping workflow graph with conditional edges |
| [`28-graph-map`](28-graph-map) | Declarative `map` fan-out workflow node |
