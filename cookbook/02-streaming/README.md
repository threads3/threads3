# 02-streaming — event stream

`Client.Watch` delivers a run's events as they happen: tool.proposed / tool.completed / message.delta / run.finished.

Run: `go run ./cookbook/02-streaming` (fake model by default; `-live` uses a real provider, resolved from the environment like the CLI).
