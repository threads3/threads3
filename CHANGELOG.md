# Changelog

All notable changes to the framework will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) once `v1.0.0` is released. While pre-1.0, breaking changes are called out under `Changed` / `Removed` and tracked in [docs/migration.md](docs/migration.md).

## [Unreleased]

### Added
- **Layered agent APIs:** `kernel` (durable Pregel state graphs, subgraphs, node cache, functional `@entrypoint`/`@task` API, `DurabilitySync`/`Async`/`Exit`, `BeginEffect`/`Reconcile`, cross-process thread leases, `kernel/inspect` debugger UI), `agentkit` (tool-calling agents, middleware hooks, `Restrict` permissions, `mwtest` contract checker, `prebuilt` middleware, typed state schemas, structured output), and `deep` (one-call deep agent with planning, filesystem backends, sync/async sub-agents, skills, memory, QuickJS interpreter, harness profiles, MCP).
- **Declarative workflows on the kernel:** `graph/kernelgraph` compiles stored `graph.Graph` JSON documents onto the durable kernel.
- **Zero-SDK model and protocol integrations:** stdlib-only adapters for Anthropic, OpenAI (Chat & Responses), Gemini, Azure OpenAI, Vertex AI, Amazon Bedrock (Converse Stream), OpenAI-compatible vendors, MCP (stdio & Streamable HTTP), A2A 1.0, ACP, AG-UI, A2UI 1.0, and OTLP/HTTP OpenTelemetry export.
- **Storage & retrieval:** SQLite, PostgreSQL (with pgvector), and MySQL backends for engine state, checkpoints (`storesaver`), and long-term `kvstore`; `rag` loaders, splitter, index, and `search_documents` tool.
- **Sandboxing & remote execution:** local Seatbelt (macOS) / bubblewrap (Linux) exec sandbox, SSRF guard (`netguard`), remote device hub, and remote sandbox drivers (E2B, Docker/Podman, Daytona, Runloop, plus standalone Modal module).
- **CLI & serving:** `threads3 new` project scaffolder, `threads3 inspect`, `serve.Run` for serving Go-built deep agents over HTTP/A2A, and runnable `cookbook/` examples.
- **Developer experience & testing:** concise typed tool constructors (`tool.ReadOnly`, `tool.Write`, `tool.External`, `tool.New`, `tool.UserError`), single-package `deep` ergonomics (`Chat`, `StreamChat`, `StreamText`, `Approve`, multimodal `PromptWith`/`ImageFile`/`PDFFile`/`ImageURL`, re-exported event kinds and approval helpers), first-class `EventToolStart` / `EventToolResult` stream events, built-in `prebuilt.Logging` (`slog`) middleware, lightweight zero-engine HTTP+SSE adapter (`agentkit/agenthttp`), one-call debugger helpers (`InspectHandler` / `ServeInspector`), scripted testing DSL (`fake.Script`, `fake.Call`, `fake.Reply`) with `agentkit/agenttest` assertions, sentinel provider errors (`provider.ErrNoProvider`, `provider.ErrMissingAPIKey`), and `serve.Agent` / `serve.Config.ModelSpec`.
- **Documentation & engineering policies:** `SECURITY.md`, `CONTRIBUTING.md`, `LICENSE` (Apache-2.0), categorized `cookbook/README.md`, and automated doc/layering checks.
