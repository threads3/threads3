# 05-sub-agents — 子代理

父 Agent 通过 `task` 工具把工作委派给命名子代理（`Definition.SubAgents` 白名单 + `Config.SubAgents` 定义表），子代理是独立的持久 run，输出打印父子 run 树。

运行：`go run ./cookbook/05-sub-agents`（`-live` 用真实供应商）。
