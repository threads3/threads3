# 07-durable-resume — crash recovery

The engine is closed while a run's tool is blocked and reopened on the same store: recovery dispatches the unfinished call again and the run completes — durable execution.

Run: `go run ./cookbook/07-durable-resume` (`-live` uses a real provider).
