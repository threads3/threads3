# 阶段 3：模型目录、上下文流水线、回调与 tracing、team / Task

状态：设计稿。依赖阶段 1（`agent`、`log`）和阶段 2（`dev` 的上下文检视器、成本视图使用本阶段的数据）。工期估计 3–4 周。

## 1. 模型层（借鉴 Pi 的 pi-ai）

### 1.1 模型目录

```go
type Model struct {
    Provider, ID, Display string
    Context        int          // 上下文窗口（token）
    MaxOutput      int
    Inputs         []Modality   // text, image, pdf, audio, video
    Features       Features     // Tools, ParallelTools, Thinking, StructuredOutput, PromptCache, Vision
    Price          Price        // 每百万 token：Input, Output, CacheRead, CacheWrite；按上下文长度分档
    Deprecated     *time.Time
    Aliases        []string     // "claude-sonnet-latest" → 具体版本
}

type Catalog interface {
    Lookup(spec string) (Model, bool)      // "anthropic:claude-sonnet-4-5"
    List(filter Filter) []Model
}

func DefaultCatalog() Catalog              // 内置 JSON，随版本更新
func LoadCatalog(r io.Reader) (Catalog, error)
func Merge(cs ...Catalog) Catalog          // 用户覆盖内置
```

- 内置目录是一个 JSON 文件（`model/catalog/models.json`），由 `scripts/update-model-catalog.py` 从 models.dev 的公开模型/价格数据生成；`.github/workflows/model-catalog.yml` 每周刷新，有变化自动提 PR。选择 models.dev 作为聚合数据源而不是逐厂商抓取价格页，因为它是结构化公开数据且可避免脆弱 HTML 解析；私有或供应商修正数据用 `catalog.Merge` 覆盖。
- `ext.Registry.Model` 注册的 provider 可以通过 `ext.Registry.ModelCatalog` 同时注册目录条目（私有部署、微调模型）；`ext.Host.Catalog` 返回内置目录加扩展覆盖，`Host.Model` 会用条目收紧返回模型的能力声明。
- 用途：成本计算（`dev` 成本视图、`CostBudget`）、上下文预算（第 2 节）、能力检查（请求带图片但模型不支持时，`UnsupportedContent` 提前降级）。

### 1.2 统一消息与跨厂商切换

- `schema.Message` 已经是统一表示；本阶段补齐**有损转换的规则表**并用契约测试固定：

| 内容 | Anthropic | OpenAI Responses | OpenAI Chat 兼容（DeepSeek、Ollama…） | Gemini |
|---|---|---|---|---|
| thinking 块 | 原样（含签名） | reasoning item（加密内容原样回传） | `reasoning_content` 字段或丢弃 | thought parts |
| 跨厂商 thinking | 丢弃签名，转成带标记的文本或丢弃（可配置） | 同左 | 同左 | 同左 |
| 并行工具调用 | 支持 | 支持 | 视模型 | 支持 |
| 工具结果含图片 | 支持 | 支持 | 转成文字描述 + 附件引用 | 支持 |

- **中途换模型**：同一线程前半段用 A、后半段用 B，日志里每条 assistant 消息记录产生它的 provider/model；各 provider adapter 在构造 wire 请求前按目标协议做复制转换（实现时不让 `BuildView` 猜测目标模型）。`modeltest` 增加"跨厂商续聊"用例。

P3M1 实现边界（2026-12-06）：`schema.Message.Provider` 记录产生消息的 provider；新 adapter 还会给 thinking/redacted thinking 写 `threads3.thinking_protocol` 元数据，以区分 Anthropic、OpenAI Responses、OpenAI Chat 和 Gemini。`model.ConvertRequest` 在 adapter 构造 wire 请求前复制请求并转换，绝不原地修改：原生协议的加密/签名状态原样保留，跨协议 thinking 默认丢弃；`Request.Options["threads3.foreign_thinking"]="text"` 时转换成明确标记的 `<foreign-thinking>` 文本。OpenAI Chat 目标会把工具结果里的图片/文档/音视频替换成文本附件引用。未带协议元数据的历史消息按保守规则处理：Gemini/Anthropic 可凭 provider/签名推断一部分，OpenAI chat 与 Responses 的旧加密状态无法恢复区分；这种历史 ambiguity 不冒充无损迁移。

### 1.3 路由与虚拟模型

```go
type Router interface {
    Pick(ctx context.Context, req *agent.ModelRequest) (model.Model, error)
}
```

内置策略：按成本优先、按能力（有图片就选 vision 模型）、按上下文长度（超过窗口切长上下文模型）、按失败回退（替代现在的 `ModelFallback`）。虚拟模型 = 名字 + Router，例如 `auto:cheap`。

P3M1 实现边界（2026-12-06）：`model.Router` 使用 `*model.Request`（`agent.ModelRequest` 是它的别名，避免 model→agent 反向依赖）。`model/router.Pool` 先按媒体、工具、结构化输出、thinking 和估算上下文过滤，再按本次请求估算成本排序；`Failover` 只在流尚未产出任何事件前切换，避免把半截回复重复发给用户。provider 内置 `auto:cheap` 与 `auto:capable` 两个虚拟模型，未配置对应 vendor key 的候选会被跳过；应用可以用 `router.Pool` 定义自己的候选集。目录能力用于收紧 adapter 的能力声明，上下文/输出窗口取二者较小的非零值，避免 catalog 数据比部署实际限制更激进。`Catalog.Merge` 是应用覆盖入口。目录用 `price_known` 区分显式 0 价格（免费模型）和价格数据缺失，避免把未知价格当成免费。models.dev 只发布 deprecated 状态而不发布准确的弃用日期，因此生成数据的 `Deprecated` 时间目前为空；状态过期模型仍保留在目录中，避免破坏现有线程的可解释性。models.dev 没有单独的 parallel-tool 字段；生成器只对 Anthropic/OpenAI/Gemini 原生 wire 协议标记 true，OpenAI 兼容厂商保守标记 false。

### 1.4 实时与多模态输出（P2，接口先定）

`model.Realtime`（双向音频流）和 `model.ImageGen` 只定接口与事件类型，实现放到后续版本。

## 2. 上下文工程流水线

### 2.1 问题

现在上下文组装散落在多个中间件里（summarization、truncate_args、clear_tool_results、prompt_caching、compact_tool、filesystem 的结果落盘），顺序靠注册顺序隐式决定，无法回答"这次请求每一段占多少 token、为什么被裁掉"。

### 2.2 设计

把"从日志到模型请求"做成显式的流水线：

```
日志 ──BuildView──▶ View ──Sections──▶ Budget ──Transforms──▶ CacheLayout ──▶ ModelRequest
```

```go
type Section struct {
    Name     string        // "system.base", "system.skills", "agents_md", "tools", "history", "todo"...
    Priority int           // 预算不足时低优先级先裁
    Sticky   bool          // 不随轮次变化（利于缓存）
    Content  []schema.Block
    Tokens   int           // 由 tokenizer 估算或 provider 计数接口精确计算
}

type Transform interface {
    Name() string
    Apply(ctx context.Context, p *Plan) error   // 可以改写、裁剪、落盘、摘要
}

type Plan struct {
    Model    catalog.Model
    Sections []Section
    Budget   Budget          // 窗口、预留输出、各段上限
    Trace    []Decision      // 每个 Transform 做了什么（进入日志，供 dev 检视器展示）
}
```

内置 Transform（按默认顺序）：

| Transform | 作用 | 对应现有实现 |
|---|---|---|
| `offload_results` | 大工具结果写入文件后端，消息里只留路径和摘要 | deep filesystem offload |
| `truncate_args` | 旧的 write/edit 参数截断 | `truncate_args` |
| `clear_tool_results` | 很早的工具结果替换成占位符 | `clear_tool_results` |
| `summarize` | 超过阈值（默认窗口 85%）时折叠早期历史，原文归档 | `summarization` |
| `fit` | 仍超预算时按优先级裁段 | 新增 |
| `cache_layout` | 把 Sticky 段排在前面，按 provider 规则放缓存断点（Anthropic 最多 4 个 breakpoint；OpenAI/DeepSeek 保持前缀稳定） | `prompt_caching` |

- 压缩策略可替换：扩展通过 `compaction/*` 事件或注册自己的 `summarize` Transform（Pi 允许扩展定制压缩）。
- 每次请求的 `Plan.Trace` 写成 `context_plan` 日志条目，`dev` 上下文检视器直接展示；也用于回归测试（第 5 节）。
- 缓存命中率作为指标输出（`usage.cache_read / usage.input`），目标在长线程上 > 70%。

P3M2 实现边界（2026-12-06）：上下文流水线实现为公开包 `agent/contextplan`。`NewPlan` 从已经由 `BuildView` 和 prompt/tool 投影组装出的 `model.Request` 复制一份工作副本，把 system markdown 段、工具和历史切成 `Section`；`Transform` 不原地修改请求，审计结果写入每个成功模型调用随回复原子提交的 `agent.context_plan` 日志条目。条目只记录段落名、优先级、sticky、token 数和 transform trace，不重复复制完整提示词/消息正文。

内置 Transform 顺序固定为 `offload_results → truncate_args → clear_tool_results → summarize → fit → cache_layout`。deep 默认用它替换原先分散的 `truncate_args`/`summarization`/`prompt_caching` 中间件组合；`compact_tool` 仍保留为模型可主动调用的压缩入口。默认中间件名变为 `context_pipeline`，可用同名 middleware 整体替换；扩展不直接替换它，而使用 interceptable `compaction/summarize` 事件改写摘要输入或接管摘要生成。`WithoutSummarization` 的语义不变。`model.TokenEstimator` 存在时 pipeline 用它做总量预算判断，段落 token 仍用 deterministic estimate；provider 原生计数端点不在本里程碑默认开启，避免每次模型调用引入多次额外网络请求。

`fit` 的硬上限优先裁剪最旧的完整轮次，保证 tool_use/tool_result 不成对拆开；显式 `Budget.SectionLimits` 先作用于 history、tools 和非 base system 段。`cache_layout` 保持 system/tools 稳定前缀并写入 Anthropic cache TTL 标记；Anthropic adapter 继续负责最多 4 个 breakpoint 的具体放置，OpenAI 兼容 provider 依赖稳定前缀自动缓存。dev `/v1/dev/threads/{id}/context` 返回最新 `context_plan` 并在 Context 视图展示 trace；Usage 视图输出 cache hit rate（cache read / total input）。

## 3. 统一回调与 tracing

### 3.1 回调

```go
type Handler interface {
    OnStart(ctx context.Context, info RunInfo, input any) context.Context
    OnEnd(ctx context.Context, info RunInfo, output any)
    OnError(ctx context.Context, info RunInfo, err error)
    OnStream(ctx context.Context, info RunInfo, chunk any)
}

type RunInfo struct {
    Kind      Kind     // agent, model, tool, retriever, step, flow_node
    Name      string
    Thread    string
    Path      []string // 子 agent / 子工作流路径
    StepKey   string   // durable 步骤键
    Attrs     map[string]any
}
```

- 回调**由持久执行路径同步产生**：agent 在持久输入、durable model step 和 tool step/effect 的同一生命周期边界触发回调；这些边界正是写入 `input`/`message`/`usage` 或 tool result 的位置。memoized 重放不执行 model/tool body，因此不会重复产生回调；显式 keyed input 的已完成重放会标记 `RunInfo.Replay=true`，默认不送达，可用 `CallbacksConfig.ReplayEvents` 打开。实现上不是单独扫描日志投影的第二套事件源。
- 与 `ext` 的关系：回调是只读观察，输入/输出按值复制；需要拦截用 `ext` 的可拦截事件。
- 注册方式：`agent.WithCallbacks(h...)`；`Config.Callbacks.Handlers` 也可直接注入；扩展通过 `ext.Registry.Middleware(agent.WithCallbacks(h))` 注册。`durable` 在实际执行 step body 时发出 `step` 事件（memoized replay 不执行 body，因而不重复），`flow` 在实际执行节点时发出 `flow_node`；`KindRetriever` 是统一 `RunInfo` 的扩展枚举，retriever 适配器接入时复用同一接口，不另建事件体系。

### 3.2 tracing 出口

| 出口 | 模块 | 说明 |
|---|---|---|
| OpenTelemetry | `x/tracing/otel` | 遵循 OTel GenAI 语义约定（`gen_ai.*` 属性、事件）；span 树：agent → turn → model / tool → 子 agent |
| Langfuse | `x/tracing/langfuse` | trace/observation/generation 映射，带 usage 和成本 |
| LangSmith | `x/tracing/langsmith` | run tree 映射 |
| Phoenix / OpenInference | `x/tracing/openinference` | OpenInference 语义 |
| 扣子罗盘（cozeloop） | `x/tracing/cozeloop` | 对齐 Eino 生态 |

共同要求：采样、默认脱敏（prompt/输出只有 `IncludeContent` 时上报）、批量异步发送、发送失败不影响 agent 运行。`x/tracing` 提供统一的异步批量 Handler；`x/tracing/otel` 是新的 OTLP/HTTP GenAI 出口。`integrations/otel` 的 middleware 作为兼容层保留以免破坏现有用户，新代码应迁到 `x/tracing/otel`；`integrations/otel/otelsdk` 已使用修复 GO-2026-6974 的 OpenTelemetry v1.47.0。OpenInference 与 cozeloop 出口实现为 OTLP 语义 profile，而不是引入厂商重型 SDK。

## 4. 多 agent 与 Task

### 4.1 原语

| 原语 | 语义 | 实现 |
|---|---|---|
| `AgentTool(a)` | 把一个 agent 当作工具调用；子线程隔离上下文，可恢复、可审批 | `durable.Child` |
| `Transfer(to, policy)` | 把对话控制权交给另一个 agent（同一线程）；`policy` 决定历史怎么改写：完整、只保留摘要、只保留最近 N 轮、自定义 | 写 `handoff` 条目，循环切换当前 agent |

### 4.2 工作流型 agent（都是 durable 函数）

```go
team.Sequential(name, agents...)            // 依次执行，前一个的输出作为后一个的输入
team.Parallel(name, agents..., team.Merge(fn))
team.Loop(name, body, until func(Result) bool, max int)
team.Supervisor(supervisor, workers...)     // 主管用 AgentTool 调度 worker
team.PlanExecute(planner, executor, replanner)
```

`agentkit/multi` 的 Swarm（= 带粘性的 Transfer）和 Ensemble（= Parallel + Merge）用上述原语重写，作为 cookbook 示例保留。

### 4.3 Task 与产出校验（借鉴 CrewAI）

```go
type Task[T any] struct {
    Description    string
    ExpectedOutput string                    // 进入 prompt，告诉模型产出要求
    Agent          *agent.Agent
    Guardrails     []Guardrail[T]            // 校验函数或 LLM 评审
    MaxRetries     int                       // 不合格时带着错误重试，默认 2
    Context        []AnyTask                 // 依赖的上游 Task，其输出注入上下文
}

type Guardrail[T any] func(ctx context.Context, out T) error

func Run[T any](c durable.Ctx, t Task[T], input string) (T, error)
```

- 输出类型 `T` 走 `agent.Output[T]` 的结构化输出。
- 内置 Guardrail：JSON Schema、正则、长度、`LLMJudge(criteria)`（用便宜模型评审）。
- CrewAI 的 role / goal / backstory 只作为 prompt 模板（`team.Persona`）提供，不进核心类型。

### 4.4 P3M4 实施边界（已按实现修正）

- Go 的工具必须有名称和 schema，所以 `AgentTool` 的实际签名是 `team.AgentTool(name, description, child)`；child input 带稳定幂等 key，编排层标记为 idempotent。child 若暂停审批，AgentTool 结果显式返回 child thread 与 pending key；workflow helper 不携带 partial answer 继续，而是在父 workflow 上写 `PendingAgent` await，宿主先恢复 child 再答复父 workflow。不把 child 强行嵌入 `durable.Child`，因为 `agent.Agent` 自己是持续输入循环，`durable.Child` 的完成式 child workflow 语义不适合直接套用它。
- `Transfer` 同线程、跨线程禁止（跨线程用 `AgentTool`）。transfer tool 用 `agent.WriteEntries` 把 history rewrite 与 `team.handoff` 原子提交，并用新增的 `tool.Result.EndTurn` 让当前轮在工具结果提交后结束；`team.Router` 读取 handoff 并负责后续输入的目标切换。`EndTurn` 是保留给控制转移工具的低级原语，普通工具不应设置。
- Go 不支持在 variadic agents 后再写 `team.Merge(fn)`，所以 `Parallel` 实际签名是 `team.Parallel(name, merge, agents...)`。`Supervisor` 实际签名接收 supervisor 与 workers map；`WorkerTools` 用来给 supervisor 装配 worker 工具。`PlanExecute` 增加 max 参数（默认 3）。
- `Task[T]` 不隐式重建 agent：调用方必须用兼容 `T` 的 `agent.OutputSpec` 配置 agent；`team.OutputSchema[T]()` 提供与 `tool.Typed` 相同的结构体 schema 推导。`Context` 中的依赖 task 会先递归执行并把 JSON 输出注入 prompt。
- Swarm / Ensemble 不再恢复旧 agentkit API；`cookbook/13-team` 用 `Transfer` + `Router` 和 `Parallel` + merge 展示等价模式。

## 5. 测试策略

- 模型目录：价格与能力字段的 schema 校验；别名解析；`Merge` 覆盖规则。
- 跨厂商转换：`modeltest` 增加转换矩阵用例，每对 provider 至少覆盖 thinking、并行工具、图片结果三种情况（用录制的 provider 响应，离线运行）。
- 上下文流水线：给定日志 + 模型目录，`Plan` 结果做黄金文件测试；预算边界（刚好等于窗口、超 1 token）；缓存断点位置测试。
- 回调：重放不重复触发；子 agent 路径正确；与日志条目一一对应。
- tracing：用内存 exporter 断言 span 树结构和 GenAI 属性。
- team / Task：fake model 脚本覆盖重试、guardrail 失败、Transfer 历史改写、Supervisor 嵌套审批。

## 6. 里程碑

| 周 | 交付 |
|---|---|
| 1 | 模型目录 + 价格/能力数据 + 路由；跨厂商转换规则表与契约测试 |
| 2 | 上下文流水线（Section、Budget、6 个 Transform、context_plan 条目） |
| 3 | 回调 + OTel GenAI + Langfuse；其余出口 |
| 4 | team 原语、工作流型 agent、Task/Guardrail；cookbook 更新 |

## 7. 风险与待决问题

| 风险 / 问题 | 应对 |
|---|---|
| 价格数据过期 | 每周自动对比脚本 + 用户可覆盖；成本视图标注数据日期 |
| tokenizer 估算不准 | 支持 provider 计数接口（Anthropic count_tokens、Gemini countTokens），估算只做兜底 |
| Transform 顺序争议 | 默认顺序固定并文档化；用户可以用 `ext` 替换或插入 |
| 待决：`Transfer` 是否允许跨线程 | 倾向不允许（跨线程用 AgentTool），保持语义简单 |
| 待决：tracing 出口是否进主模块 | 倾向全部独立 module，主模块只留回调接口 |
