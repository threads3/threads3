# agentkit structured output — agent notes

Read `AGENTS.md` first. `output.go` implements LangChain's ToolStrategy + ProviderStrategy.

- `WithOutput[T]()` / `WithResponseSchema` add a `respond` tool → `StructuredResponse` + ToolEnd; `Output[T](res)`. Invalid input → validation error result (model retries); several respond calls in one reply → all refused.
- A model with `Capabilities.StructuredOutput` offered no other tool gets `ResponseFormat` instead (prompt line adjusted; a wrapper swapping in a model without it gets the tool back, `restoreOutputTool`).
- Internal `structured_output` after_model hook (registered first = runs last): a text-only reply that is a valid answer (`JSONAnswer(text, schema)`: bare object / ```json fence, validated, compact — the one text-answer parse, also the engine's output spec and deep's task response_schema) is taken (JumpEnd); else one request-only reminder per run (channel `structured_output_nudge` = reminded reply id), the second text-only reply ends without an answer (`ErrNoOutput`).
