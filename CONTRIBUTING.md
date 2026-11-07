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
THREADS3_KERNEL_LOOP=1 go test -race -count=1 ./runtime/   # the kernel turn loop
```

For live tests against a real model, put a key in the environment (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY` or `OPENROUTER_API_KEY`) and run `go test -tags live ./local/ -run Live`.

## Ground rules

- **Never commit keys.** API keys come only from environment variables. Never write them to files, logs or test fixtures.
- **No vendor SDKs.** Model providers, MCP and the store backends are implemented on the standard library plus a short list of dependencies (see `go.mod`). A new dependency needs a pinned version published at least 7 days ago.
- **Durability is a contract.** If you change persistence or execution, keep these guarantees and add a test for them:
  - A task or tool call that already finished never runs twice.
  - A side effect interrupted mid-flight is reconciled, not repeated.
  - State writes commit together with the outcome that produced them.

  Contract suites help here: `kernel/checkpoint/checkpointtest`, `store/storetest`, `middleware/mwtest`.
- **Model output is data.** Model and tool output is rendered as text, never executed or rendered as HTML. Tools never see the engine state directory.
- **Tests run offline.** Use the scripted model (`integrations/model/fake`). Tests must not touch the real home directory: set `THREADS3_CONFIG_DIR` to a temporary directory.
- **Examples are tests.** The `Example*` functions in `kernel`, `agentkit` and `deep` are checked by `go test`; update them together with the API. Cookbook entries (`cookbook/NN-name`) each have a test too.

## Layout

- `kernel`, `agentkit`, `deep` — the public agent API: state graphs, agents with middleware, and the one-call deep agent.
- `tool`, `model`, `schema`, `integrations/model/*` — the core types and the model providers.
- `runtime`, `server`, `store`, `govern`, `middleware` — the engine and host layer used by the threads3 platform and app.

Each package with non-obvious internals keeps its notes in an `AGENTS.md` next to the code. Read it before editing the package, and keep it up to date (under 16 KB).

## Commit messages

Explain *why* the change is needed, in a few sentences. The diff already shows what changed.
