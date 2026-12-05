# Design: extension system and event vocabulary (`ext`)

Status: prototype (package `ext`, `deep.WithExtensions`, cookbook `12-extensions`). Part of the [Documentation Index](README.md).

## Goals

threads3 assembles agents from Go options only: every capability is wired at compile time, and replacing a part means editing the call site. Mature harnesses go further — DeepSeek Harness builds the whole product (model adapter, tool registry, thread log, agent loop) as plugins on Cordis, with registrations that unwind when a plugin unloads and profiles composed from layered YAML patches; Pi lets TypeScript extensions add tools, commands, providers and intercept lifecycle events, hot-reloaded. `ext` brings that model to threads3 while keeping Go's type safety:

1. **Every capability can come from an extension**: tools, middleware (including replacements of deep built-ins by name), prompt sections, model providers, host commands, event types.
2. **Registrations are effects**: each one records its undo; unloading an extension (or a failed load) reverses exactly what it registered.
3. **One event vocabulary in three domains**, so extensions observe and steer agents without importing the loop.
4. **Declarative composition**: a profile is a list of rows `{id, use, enabled, config}` built from layers; the composed result can be dumped and reviewed.

Non-goals of the prototype: hot loading of code (see Roadmap), a UI contribution API, replacing the agent loop itself.

## Model

```
Extension ──Register(Registry)──▶ Host ──Tools() / Middleware() / AgentOptions()──▶ agent / deep
   │                                │
   └─ Requirer (deps)               ├─ event catalog (EventSpec) + handlers
                                    └─ models, commands
```

- `Host.Load(exts...)` loads a batch atomically, dependency-sorted. `Host.Unload(name)` refuses while another loaded extension requires `name`. `Host.Version()` changes on every load/unload.
- What an agent captures at build time: tools, prompt sections, middleware (rebuild when `Version` changes). What it looks up per call: event handlers — subscribing or unloading a policy takes effect on running agents at the next model or tool call.

## Event vocabulary

| Domain | Purpose | API | Built-ins |
|---|---|---|---|
| session | Durable facts in a thread's thread log; survive restarts, validated on append | `SessionEvent[T](r, name, version, validate, doc)` → `log.Type[T]` | (session's own entry types) |
| agent | Observe / intercept work in flight | `NewEvent[T]`, `Subscribe`, `Dispatch` | `model/before` (rewrite system prompt, withhold tools, fail the call), `model/after` |
| capability | Policy and adapters on a seam | same | `tool/before` (rewrite input, deny with a reason), `tool/after` (incl. denied calls) |

Each event has a namespaced name, a payload version, a JSON Schema derived from its Go type, an owner, and an `Interceptable` flag: interceptable handlers may modify the payload and the first error stops the dispatch (deny); observe-only handlers all run and their errors are joined. Handlers run in load order.

Session event types are process-wide (a log may hold entries after their extension unloads): the catalog row unloads, the entry type stays registered, and reloading the same extension reuses it.

## Profiles

```yaml
# bundle
extensions:
  - id: guard
    use: acme/guard
    config: {deny: ["/secrets/"]}
# project patch
extensions:
  - id: guard
    config: {deny: ["/secrets/", "/etc/"]}   # replaces the whole config
  - id: audit
    use: acme/audit                          # inserts a row
```

`ext.Define(use, factory)` registers factories; `Compose(layers...)` applies layers in order (known id → patch Use / Enabled / Config, Config replaced wholesale so a patch states the config it means; new id → insert); `Dump` renders the result; `Boot` builds and loads it. Recommended layer order: bundled profile → project → user → command-line overlays.

## Dependency

Profiles use `go.yaml.in/yaml/v3`, the maintained continuation of `gopkg.in/yaml.v3` (used by Kubernetes), instead of a hand-written parser. The core keeps its policy of few dependencies, but a well-maintained library now beats bespoke code where it clearly helps.

## Roadmap

1. **Out-of-process extensions** (next): an extension process speaks JSON-RPC over stdio (MCP-shaped framing): it declares tools, prompt sections, commands and event subscriptions at handshake; the host proxies tool calls and interceptable events with deadlines and fail-open/closed per subscription. Gives hot reload and any-language plugins without loading code into the agent process.
2. **WASM extensions**: the same contract on wazero (already used by `deep/interpreter`), for sandboxed in-process plugins with capability grants (network, files) declared in the profile.
3. **More seams**: `fs/*` (file backend reads/writes), `compaction/*` (replace the summarizer), `session/append` (projections), `telemetry/*`.
4. **Agent-loop replaceability**: the agent loop as a registered service, so a profile can swap the driver (DeepSeek Harness' `agent-loop` plugin).
5. **Trust**: project-local profiles load only after the project is trusted (reuse `internal/trustpin`), extension signatures, and per-extension permission grants (the phase-4 middleware permission system on contributed middleware).
