# 01 — Minimal Agent

Open a local client → submit a run → wait for the result.

```sh
go run .              # fake model (no key needed)
go run . -live        # a real provider when ANTHROPIC_API_KEY / OPENAI_API_KEY is set
```

Notes: `local.Open` sets up the lock, SQLite and the engine in one call;
`Client.Start` wraps Submit; `WaitTerminal` waits for the run to end.
