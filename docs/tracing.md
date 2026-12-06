# 统一回调与 tracing

`agent.Handler` 是只读执行观察接口：

```go
type Handler interface {
    OnStart(ctx context.Context, info RunInfo, input any) context.Context
    OnEnd(ctx context.Context, info RunInfo, output any)
    OnError(ctx context.Context, info RunInfo, err error)
    OnStream(ctx context.Context, info RunInfo, chunk any)
}
```

注册：

```go
handler := oteltrace.NewHandler(oteltrace.Config{Endpoint: endpoint}, tracing.HandlerConfig{})
a, _ := agent.New(agent.Config{
    Model: model,
    Middleware: []agent.Middleware{agent.WithCallbacks(handler)},
})
defer handler.Close()
```

也可以直接使用 `agent.Config.Callbacks.Handlers`；扩展可通过 `ext.Registry.Middleware(agent.WithCallbacks(h))` 注册同一个 observer。`OnStart` 返回的 context 会传给同一 span 的结束回调和子 span，因此 exporter 不需要全局状态即可建立 agent → model/tool → 子 agent 的树。

## 语义

- 核心 agent 发出 `agent`、`model`、`tool`；`RunInfo.Path` 是 root-first 的 agent 委派路径（例如 `parent/child`）。`durable` 在实际执行 step body 时发出 `step`，`flow` 在实际执行节点时发出 `flow_node`。`retriever` 是同一 `RunInfo` 契约下的扩展类型。
- 回调在持久输入、durable model step、tool step/effect 的生命周期边界产生。memoized durable 重放不会重新执行模型或工具 body，因此不会重复触发这些回调。
- 已完成 keyed input 被重试时是显式重放，`RunInfo.Replay=true`；默认不送达。设置 `agent.CallbacksConfig{ReplayEvents: true}` 可观察这类重放。
- 输入、输出和 chunk 交给 handler 前按 JSON 深拷贝。handler 不得修改 agent 状态，也不应做阻塞 IO。
- 需要拦截、改写或审批时使用 `ext` 的可拦截事件，不要使用 callbacks。

## x/tracing

`x/tracing` 提供所有出口共用的异步批量 Handler：

- `SampleRate`：采样率，默认 1。
- `IncludeContent`：默认 false，不上报 prompt、输出、工具参数、chunk 或原始错误文本；metadata、usage 和成本仍会上报。
- `BatchSize`、`FlushInterval`、`QueueSize`：批量和队列控制。
- exporter 错误只在后台丢弃，不影响 agent 执行。
- 事件携带 root-first 的 `SpanPath`；出口可以在事件跨批或父子结束顺序交错时重建 span 树。

模型 cost 在 `model/catalog` 能识别 `provider:model` 且有价格数据时写入 `threads3.cost_usd`；无法识别时不伪造成本。

## 出口

| 包 | 映射 |
|---|---|
| `x/tracing/otel` | OTLP/HTTP JSON，OTel GenAI `gen_ai.*` 属性；model 为 client span，tool/agent 为 internal span |
| `x/tracing/langfuse` | trace/observation/generation；usage 与可得 cost；Basic Auth |
| `x/tracing/langsmith` | run tree；agent/chain、model/llm、tool/tool、retriever/retriever |
| `x/tracing/openinference` | OTLP transport 上的 OpenInference span kind、token、input/output 属性，适合 Phoenix |
| `x/tracing/cozeloop` | OTLP transport 上的 cozeloop/Eino 对齐属性 |

OpenInference 和 cozeloop 使用 OTLP profile，不引入厂商 SDK。所有出口都是 stdlib-only。

## 从 integrations/otel 迁移

现有 `integrations/otel.Exporter.Middleware()` 保持兼容，但它是旧的 middleware 埋点。新代码改用：

```go
h := oteltrace.NewHandler(oteltrace.Config{Endpoint: endpoint}, tracing.HandlerConfig{})
agent.WithCallbacks(h)
```

`x/tracing/otel.FromEnv` 继续读取标准 `OTEL_EXPORTER_OTLP_*` 环境变量；`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 按规范视为完整 traces URL，`OTEL_EXPORTER_OTLP_ENDPOINT` 视为 collector 根地址并自动追加 `/v1/traces`。手工构造 `Config.Endpoint` 时默认使用根地址，完整 traces URL 需设置 `Config.TracesEndpoint`。`integrations/otel/otelsdk` 仍适用于需要把 span 接到应用自身 OTel SDK `TracerProvider` 的场景。
