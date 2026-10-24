# 27 — Graph Loop

并行分支 + 人工中断：两个 branch 并发执行，各自把发现 append 进
同一个 state 键（`reducer=append` 合并而非覆盖），然后 `interrupt`
节点把 run 停在 `waiting(input)`，等人工确认后结束。

```sh
go run .
# findings: ["finding-A","finding-B"]
# confirm? type your answer: ok
# [succeeded] ok
```

要点：parallel 分支最多并发 4 个，step 的 branch 字段记为
`p:<node>:<i>`；interrupt 在 `waiting(input)` 期间进程退出也不会丢
——重新 `local.Open` 同一 workspace 后 run 仍在等待，`ProvideInput`
（或 HTTP `POST /v1/runs/{id}/graph-input`、CLI 提示）即可恢复。
