# x/tracing — agent notes

`x/tracing` is a composition layer above `agent`. It contains the shared asynchronous batching/redaction/correlation handler and vendor exporters.

## Invariants

- Exporters are stdlib-only and must never put API keys in errors, attributes, logs or tests.
- `IncludeContent` defaults to false; payload-bearing `Input`, `Output` and `Chunk` must stay nil unless explicitly enabled. Usage, span names, identifiers, metadata and catalog-derived cost are not content.
- Export failures, queue overflow and exporter panics must not affect agent execution. If a future exporter cannot safely recover internally, isolate it before enqueueing.
- Span correlation comes from the context returned by `OnStart`; do not key mutable global span state only by thread, since concurrent invocations can share a thread boundary through child agents.
- OTLP semantic profiles (`openinference`, `cozeloop`) reuse `x/tracing/otel` transport rather than adding vendor SDK dependencies.
