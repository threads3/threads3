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

Engine / host runtime examples (Track 2 & Track 3: `local`, `engine`, `server`, `serve`, `govern`, `graph`) live in the companion `github.com/threads3/runtime` module (`cookbook/`).
