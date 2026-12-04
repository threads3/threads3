# 设计文档：路线图

threads3 从"Go 版 LangGraph"演进为"Go 原生持久 agent 运行时"的分阶段设计。每份文档包含目标、API 草图、与现有代码的映射和迁移、测试策略、里程碑、风险和待决问题。

| 阶段 | 文档 | 内容 | 工期 |
|---|---|---|---|
| 1 | [phase1-core.md](phase1-core.md) + [design-ext.md](../design-ext.md) | 核心重写：`log` / `durable` / `agent` / `deep`，扩展系统与事件词汇表 | 4–6 周 |
| 2 | [phase2-surfaces.md](phase2-surfaces.md) | `serve` 服务端与多协议、`dev` 开发者工作台、`threads3 code` 参考应用 | 4–6 周 |
| 3 | [phase3-models-context.md](phase3-models-context.md) | 模型目录与跨厂商切换、上下文流水线、回调与 tracing、team / Task | 3–4 周 |
| 4 | [phase4-ecosystem.md](phase4-ecosystem.md) | 组件生态（检索、向量库、Loader）、统一记忆、评测与回归 | 4 周 |
| 5 | [phase5-hardening.md](phase5-hardening.md) | 自我改进闭环、安全加固、资产管理、Python / TypeScript SDK | 4 周 |

阶段间依赖：2 依赖 1；3 依赖 1，并为 2 的工作台提供数据；4 依赖 1 和 3；5 依赖 2、3、4。
