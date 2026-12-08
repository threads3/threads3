# Contributing to threads3

Thanks for helping. This guide covers the checks every change must pass and the conventions the code relies on.

## Before you send a change

```sh
gofmt -l .                    # must print nothing
go vet ./...
go test -race -count=1 ./...
```

If you touch storage or the runtime, also run the database suites. They need PostgreSQL 17 binaries or podman/docker:

```sh
./scripts/pgtest.sh           # throwaway PostgreSQL cluster
./scripts/mysqltest.sh        # throwaway MySQL 8.4 container
```

Every package, tests included, must also compile on the other supported systems:

```sh
for os in linux darwin windows; do GOOS=$os GOARCH=amd64 go vet ./...; done
```

Fuzz targets (`go test -run '^$' -fuzz FuzzName -fuzztime 30s ./pkg/`) guard parsers and security boundaries: `policy` (FuzzCommandMatches), `backend` (FuzzClean, FuzzFilesystemConfinement), `tool` (FuzzTypedDecode), `mcp`, `internal/sse`, `rag/pdf`, `integrations/model/bedrock`. Run the relevant one when you touch that code, and add a failing input as an `f.Add` seed when you fix a bug it found.

For live tests against a real model, put a key in the environment (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY` or `OPENROUTER_API_KEY`) and run `go test -tags live ./deep/ -run Live`.

## Ground rules

- **Never commit keys.** API keys come only from environment variables. Never write them to files, logs or test fixtures.
- **No vendor SDKs.** Model providers, MCP and the store backends are implemented on the standard library plus a short list of dependencies (see `go.mod`). A new dependency needs a pinned version published at least 7 days ago.
- **Durability is a contract.** If you change persistence or execution, keep these guarantees and add a test for them:
  - A task or tool call that already finished never runs twice.
  - A side effect interrupted mid-flight is reconciled, not repeated.
  - State writes commit together with the outcome that produced them.

  Contract suites help here: `log/logtest`, `kv/kvtest`, `store/storetest`, `agent/mwtest`, `backend/backendtest`, `model/modeltest` (every model adapter's tests stream through `modeltest.Stream`).
- **Model output is data.** Model and tool output is rendered as text, never executed or rendered as HTML. Tools never see the engine state directory.
- **Tests run offline.** Use the scripted model (`integrations/model/fake`). Tests must not touch the real home directory: set `THREADS3_CONFIG_DIR` to a temporary directory.
- **The public API is pinned.** `api/*.txt` lists every exported name of the public packages; `go test ./internal/apicheck` fails when the code differs. Accept a deliberate change with `THREADS3_UPDATE_API=1 go test ./internal/apicheck`, and note removed or changed lines (breaking changes) in `CHANGELOG.md` and `docs/migration.md`.
- **Examples are tests.** The `Example*` functions in `agent` and `deep` are checked by `go test`; update them together with the API. Cookbook entries (`cookbook/NN-name`) each have a test too.

## Layout

- `durable`/`flow`, `agent`, `deep` — the public execution APIs: durable workflows and state graphs, agents with middleware, and the one-call deep agent.
- `tool`, `model`, `schema`, `integrations/model/*` — the core types and the model providers.
- `flow`, `store`, `integrations/store/*`, `rag`, `mcp` — typed state graphs, storage backends, retrieval, and MCP.

The framework is standalone. Applications can embed it directly; hosts can use `deep/host` to assemble serializable `agent.Definition` values into harnesses. The optional `x/serve` layer exposes registered agents over HTTP, and `cmd/threads3` provides CLI entry points. See the [selection guide](docs/choosing.md) for deployment options.

Each package with non-obvious internals keeps its notes in an `AGENTS.md` next to the code. Read it before editing the package, and keep it up to date (under 16 KB).

## Commit messages

Explain *why* the change is needed, in a few sentences. The diff already shows what changed.

## Releasing

1. Run `./scripts/bump-version.sh X.Y.Z` to update `version/version.go` and align all 7 sub-module `go.mod` requirements, then move the `[Unreleased]` notes of `CHANGELOG.md` under `## [X.Y.Z] - date` and run `./scripts/release-check.sh` to verify version consistency, API pins, doc checks, and sub-module `go.mod` requirements.
2. Tag the framework `vX.Y.Z` and push the tag: `.github/workflows/release.yml` runs `./scripts/release-check.sh`, tests the framework and sub-modules, and publishes the GitHub release notes.
3. Tag each sub-module that changed — `integrations/store/sqlite/vX.Y.Z`, `integrations/store/postgres/vX.Y.Z`, `integrations/store/mysql/vX.Y.Z`, `deep/interpreter/vX.Y.Z`, `rag/pdf/vX.Y.Z`, `integrations/sandbox/modal/vX.Y.Z`, `integrations/otel/otelsdk/vX.Y.Z`; each must require a released framework version, never `v0.0.0`.

See `docs/README.md` for the full documentation map (user docs in `docs/` and `cookbook/`; internal package notes in `AGENTS.md`).
