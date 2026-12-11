# Python and TypeScript SDKs

The SDKs are protocol clients. They do not reimplement the durable runtime: Python or TypeScript talks JSON-RPC to a `threads3` process, and `agent`/`durable` remain the source of truth for replay, approvals and exactly-once side effects.

## Protocol

Protocol version 1 is exposed by `sdk.hello` and pinned by `sdk/schema/protocol.schema.json`. SDK package versions are intended to move with the framework version at release time; protocol version changes are independent and require an explicit schema/changelog entry. The wire transport is JSON-RPC 2.0 over newline-delimited stdio or WebSocket (`/v1/rpc`). Versioned wire types are generated from the schema into pydantic models (`sdk/python/threads3/types_generated.py`) and zod schemas (`sdk/typescript/src/types_generated.ts`); `scripts/check-sdk-generated.sh` pins the generated files.

The principal methods are:

| Method | Purpose |
|---|---|
| `sdk.hello` | protocol/version handshake |
| `threads.create` | create a static-agent thread or an SDK-defined agent thread |
| `threads.get` / `threads.entries` | inspect thread state and log entries |
| `runs.create` / `runs.stream` | synchronous or streaming invocation |
| `threads.resume` | answer durable approvals/input waits, optionally streaming |
| `threads.reconcile` | record an outcome-unknown effect verdict (`background` queues it; optional `verdict.write_id` deduplicates retries) |
| `threads.steer` / `threads.fork` | steer or fork a thread |
| `sdk.tool` | server-to-client reverse invocation of a host-defined SDK tool |

`runs.stream` accepts `stream_id`; matching `run.event` notifications are wrapped as `{stream_id,event}` so concurrent streams on one connection do not mix. A final streaming response also carries the terminal `result`.

## Local mode

Local mode starts `threads3 sdk` and uses stdio. Wheel/npm packages can carry platform binaries under `sdk/*/bin/<os>-<arch>`; otherwise `THREADS3_BIN` or a `threads3` binary on `PATH` is used.

```python
from threads3 import Client, tool

@tool
def lookup(order_id: str) -> str:
    return "in transit"

async with Client(model="anthropic:claude-sonnet-4-5") as client:
    thread = await client.threads.create(tools=[lookup], model="anthropic:claude-sonnet-4-5")
    async for event in thread.stream("Where is order 42?"):
        if event.type == "text_delta":
            print(event.text, end="")
        elif event.type == "approval":
            await event.approve()
```

TypeScript uses zod input schemas:

```ts
const lookup = defineTool({
  name: "lookup",
  schema: z.object({ order_id: z.string() }),
  execute: async ({ order_id }) => "in transit",
});
```

Set `require_approval=True` (Python) or `requireApproval: true` (TypeScript) to put the reverse tool behind the durable approval middleware. A paused final result is surfaced as an `approval` event; `event.approve()` answers all non-outcome-unknown waits with `true` unless explicit answers are supplied. A client `approval_handler` / `approvalHandler` can answer automatically and continue streaming.

## Remote mode

Pass `url` / `url:` for the WebSocket JSON-RPC endpoint and `token` when the server uses bearer authentication. The remote server must enable `serve.Config.SDK`; arbitrary preassembled host agents cannot be retrofitted with connection-local dynamic tools.

## Reverse tool semantics

Host-defined SDK tools are declared as external-write, non-idempotent tools. The server invokes the client with `sdk.tool` inside the normal durable tool execution boundary. If the connection drops after the effect starts but before a result is recorded, replay pauses as outcome-unknown and must be reconciled; the framework does not silently execute the side effect twice. Client exceptions are returned as error tool results; transport failures are infrastructure errors.

Dynamic SDK agents are created per `threads.create` call. Their registration is process-local prototype state and execution is bound to the exact tenant/user that created the agent, so cross-user registry access cannot invoke another client's host tools; `x/serve` SDK mode is still intended for dedicated local/stdin processes or small trusted deployments rather than a multi-tenant control plane. Process-internal extension loading and ext YAML patch composition are intentionally not exposed through the SDK in this milestone; the only accepted profile is `sdk`, and hosts that need process-internal extensions should embed the Go API.

## Packaging

`scripts/package-sdks.sh` builds CGO-disabled `threads3` binaries for Linux/macOS/Windows amd64 and arm64 where applicable, embeds them in the Python wheel and npm package layouts, and writes release artifacts to `dist/sdk`. It also writes `threads3-remote` wheel/npm artifacts without embedded binaries for remote-only deployments. Every package remains usable without bundled binaries when `THREADS3_BIN` points to an existing installation.

## Contract tests

`sdk/contract/basic.fake.json` is one offline fake-model script. Go (`sdk/contract`), Python and TypeScript tests run it and compare the same canonical semantic event trace (`basic.events.json`). Transient model deltas and persistent message events can race inside the streaming scheduler, so the contract canonicalizes that race while preserving the semantic ordering of input, tool use, tool execution, final text and result.
