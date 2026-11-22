# 32-custom-model — your own model provider

`model.FromFunc(info, caps, fn)` turns any request → message function into a `model.Model`: a non-streaming API, a local model, or — as here — a router choosing between two models per request. Streaming providers build their stream with `model.NewStream` (deltas, then the final message; `Close` cancels the producer). `model/modeltest.Stream` checks a model against the stream contract agents rely on; the test runs it on the router.

Run: `go run ./cookbook/32-custom-model` (`-live` routes between real models).
