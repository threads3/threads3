# 08 — Approval

In `suggest` mode a file-writing tool needs approval: the run goes to `waiting(approval)`,
`Client.Wait` returns, and the user decides with `Decide`.

```sh
go run .            # the fake model proposes write_note → approval → answer y/n
go run . -live      # a real provider
```

Notes: `Wait` returns as soon as the run is waiting (not only at the end);
`Decide{Approve}` is a compare-and-swap — of concurrent deciders one wins, the others get `state_conflict`;
deny → the model gets a "denied by user" tool_result.
