# 07-durable-resume — 崩溃恢复

run 的工具阻塞时关掉引擎，用同一 store 重开：恢复逻辑重新派发未完成的调用，run 正常跑完——展示 durable execution。

运行：`go run ./cookbook/07-durable-resume`（`-live` 用真实供应商）。
