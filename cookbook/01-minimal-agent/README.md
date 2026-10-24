# 01 — Minimal Agent

打开 local client → 提交 run → 等待结果。

```sh
go run .              # 使用 fake model（无需 key）
go run . -live        # 若有 ANTHROPIC_API_KEY/OPENAI_API_KEY 则使用真实 provider
```

要点：`local.Open` 一次性搞定 flock + SQLite + runtime；
`Client.Start` 是 Submit 的便捷封装；`WaitTerminal` 等待 run 结束。
