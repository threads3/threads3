# 04 — Custom Tool

通过 `tool.Func` + JSON schema 注册自定义工具（`dice`），让 model 调用它。

```sh
go run .            # fake model 脚本中会调用 dice
go run . -live      # 真实 provider
```

要点：`tool.Func(spec, fn)` 即可得到一个工具；`local.Config.Tools`
在 coding tools 之外追加注册；`Definition.Tools` 决定 agent 能看到哪些工具。
