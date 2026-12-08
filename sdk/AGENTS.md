# sdk — language protocol clients

SDKs are protocol clients, not framework reimplementations. Python (`sdk/python`) and TypeScript (`sdk/typescript`) communicate with a `threads3 sdk` process over newline-delimited JSON-RPC on stdio, or with `x/serve` over WebSocket JSON-RPC.

Invariant boundaries:

- Do not reimplement durable execution, replay, approvals, model routing, or scheduling in SDK code. SDK convenience APIs only marshal protocol calls, consume events, and expose host-defined reverse tools.
- Reverse `sdk.tool` invocations execute inside the server's durable tool boundary. A client exception is a business-error tool result; transport failure is infrastructure failure and must preserve outcome-unknown/reconciliation semantics.
- `stream_id` is required for protocol-level stream routing because one connection can stream multiple runs concurrently.
- `sdk/schema/protocol.schema.json` is the canonical protocol type source. After editing it, run `python3 sdk/schema/generate.py` and `./scripts/check-sdk-generated.sh`; commit generated Python/TypeScript files together.
- Contract tests compare canonical semantic event order, not raw transient/persistent interleaving. Keep the Go, Python and TypeScript canonicalization logic aligned.
- Tests must stay offline and must not use real credentials or the real home directory. Use `THREADS3_BIN` plus `sdk/contract/basic.fake.json` and set `THREADS3_CONFIG_DIR` to a temporary directory.
