# 08 — Approval

`suggest` 模式下写文件工具需要审批 —— run 会进入 `waiting(approval)`，
`Client.Wait` 返回后由用户通过 `Decide` 决定。

```sh
go run .            # fake model 提议 write_note → 等待审批 → 按 y/n
go run . -live      # 真实 provider
```

要点：`Wait` 在 run 进入 waiting 时即返回（不必等结束）；
`Decide{Approve}` 是 CAS —— 并发决定者只有一个成功，其余收到 `state_conflict`；
deny → model 收到 "denied by user" 的 tool_result。
