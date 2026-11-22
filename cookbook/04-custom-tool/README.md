# 04 — Custom Tool

Register a custom tool (`dice`) with `tool.Func` and a JSON schema, and let the model call it.

```sh
go run .            # the fake model's script calls dice
go run . -live      # a real provider
```

Notes: `tool.Func(spec, fn)` is a tool; `local.Config.Tools` registers it next to
the coding tools; `Definition.Tools` decides which tools the agent sees.
