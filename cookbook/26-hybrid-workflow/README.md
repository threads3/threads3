# 26 — Hybrid Workflow

一个持久化 Graph 工作流：固定步骤与自主 Agent 混合编排。

```
normalize(compute) → research(agent) → judge(model+schema)
                          ↑                │ verdict.pass=false
                          └────────────────┘
                          verdict.pass=true → END
```

- `compute` 节点调注册的确定性函数规范化输入；
- `agent` 节点以 M2a 子 Run 机制自主调研（`MaxVisits=3` 上界）；
- `model` 节点单次调用输出 JSON，按 schema 校验、失败重试一次；
- 条件边 `verdict.pass` 为真结束，否则回到 research 继续迭代。

```sh
go run .           # fake model：预演"评审拒绝→返工→通过"的循环
go run . -live     # OpenRouter（需 OPENROUTER_API_KEY 或 OPENAI_API_KEY）
```

要点：Graph 与自主 Agent 共用同一套 runtime —— 同样的事件、审批、
预算、取消与崩溃恢复；state 按 reducer 合并，`{{key}}` 模板渲染 prompt；
`RunView.Graph` 暴露 state、frontier 与每步持久化的 graph_steps 记录。
