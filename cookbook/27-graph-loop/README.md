# 27 — Graph Loop

Parallel branches + a human interrupt: two branches run concurrently, each appending its finding to
the same state key (`reducer=append` merges instead of overwriting), then the `interrupt`
node stops the run in `waiting(input)` until a person confirms.

```sh
go run .
# findings: ["finding-A","finding-B"]
# confirm? type your answer: ok
# [succeeded] ok
```

Notes: at most 4 parallel branches run at once, a step records its branch as
`p:<node>:<i>`; an interrupt survives the process exiting during `waiting(input)`
— after `local.Open` of the same workspace the run is still waiting, and `ProvideInput`
(or HTTP `POST /v1/runs/{id}/graph-input`, or the CLI prompt) resumes it.
