# Documentation Index

All Markdown documentation in `github.com/threads3/threads3` is organized into three distinct tiers by audience so you can jump straight to what you need.

## 1. User & Developer Documentation

Start here when building agents or services with `threads3`:

| Document | Purpose |
|---|---|
| [`README.md`](../README.md) | Overview of the layers (`deep` → `agent` → `durable` → `log`), installation, optional sub-modules, and models. See [`docs/stability.md`](stability.md) for API stability. |
| [`docs/choosing.md`](choosing.md) | Recommended layer, persistence, and deployment for common scenarios, plus the boundaries between workflow and retrieval packages. |
| [`docs/guides.md`](guides.md) | Task-oriented guides: choosing a layer, production persistence & side-effect safety, debugging prompts/middleware, and customizing or restricting middleware. |
| [`docs/tracing.md`](tracing.md) | Unified callbacks and tracing exporters (OTel GenAI, Langfuse, LangSmith, OpenInference, cozeloop). |
| [`docs/evals.md`](evals.md) | Evaluation datasets, experiment comparison, capture/replay, simulated users, and CI gates. |
| [`docs/improve.md`](improve.md) | Durable self-improvement signals, optimizers, evaluation gates, asset publication and rollback. |
| [`docs/sdk.md`](sdk.md) | Python/TypeScript protocol SDKs, reverse host-defined tools, approvals, packaging and cross-language contracts. |
| [`docs/stability.md`](stability.md) | 1.0 API freeze scope and release-readiness checklist. |
| [`docs/team.md`](team.md) | Durable multi-agent delegation, transfer routing, workflow helpers, typed tasks, and guardrails. |
| [`docs/deep-middleware.md`](deep-middleware.md) | Complete reference for `deep`'s built-in middleware stack: exact assembly order, default thresholds, tools, channels, and override/removal options. |
| [`docs/design/README.md`](design/README.md) | Roadmap design documents (Chinese): phase 1 core rewrite (`log` / `durable` / `agent` / `deep`), phase 2 `serve` / `dev` / `threads3 code`, phase 3 models, context pipeline, tracing and teams, phase 4 components, memory and evals, phase 5 self-improvement, security, assets and SDKs. |
| [`docs/design-ext.md`](design-ext.md) | Design of the extension system (`ext`): reversible registrations, the three-domain event vocabulary, YAML profiles, and the roadmap to out-of-process / WASM plugins. |
| [`docs/migration.md`](migration.md) | Concept mapping from LangGraph / LangChain / Deep Agents (Python), plus breaking-change upgrade notes across `threads3` versions. |

## 2. Runnable Examples & Benchmarks

| Document | Purpose |
|---|---|
| [`cookbook/README.md`](../cookbook/README.md) | Index of all offline-runnable examples (`01-deep-agent` through `13-team`), plus GoDoc example locations. |
| [`cookbook/04-custom-model/README.md`](../cookbook/04-custom-model/README.md) | Notes on building a custom `model.Model` verified by `model/modeltest`. |
| [`cookbook/05-custom-backend/README.md`](../cookbook/05-custom-backend/README.md) | Notes on building a custom `backend.Backend` verified by `backend/backendtest`. |
| [`tools/bench/README.md`](../tools/bench/README.md) | Benchmark methodology and LangGraph comparison numbers (`Fanout`, `LongThread`, in-memory vs SQLite WAL). |

## 3. Repository Governance & Maintainer Notes

| Document | Purpose |
|---|---|
| [`CHANGELOG.md`](../CHANGELOG.md) | Release history and `[Unreleased]` changes. |
| [`CONTRIBUTING.md`](../CONTRIBUTING.md) | Verification commands, fuzz targets, coding ground rules, and release checklist. |
| [`SECURITY.md`](../SECURITY.md) | Vulnerability reporting and framework security invariants. |
| [`CODE_OF_CONDUCT.md`](../CODE_OF_CONDUCT.md) | Community code of conduct. |
| [`api/README.md`](../api/README.md) | How exported public API golden snapshots (`api/*.txt`) and `internal/apicheck` work. |

### Internal Package Notes (`AGENTS.md`)

Package-level `AGENTS.md` files are concise **internal engineering notes** (kept under 16 KB each) for contributors and coding agents working inside a package — application developers do not need to read them. See [`AGENTS.md`](../AGENTS.md) for the complete index of package notes.
