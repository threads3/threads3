# 阶段 4：组件生态、统一记忆、评测与回归

状态：设计稿。依赖阶段 1（`kv`、`durable`）、阶段 3（回调、模型目录）。工期估计 4 周。

## 1. 组件生态（对标 Eino 组件与 eino-ext、LangChain integrations）

### 1.1 核心接口（放在 `x/rag`，主模块不引入）

```go
type Document struct {
    ID       string
    Content  string
    Blocks   []schema.Block      // 图片、表格等非文本内容
    Metadata map[string]any      // source, page, section, mime, created_at...
}

type Loader interface {
    Load(ctx context.Context, src Source) iter.Seq2[Document, error]   // 流式，支持大文件
}
type Transformer interface {            // 切分、清洗、去重、元数据抽取
    Transform(ctx context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error]
}
type Embedder interface {
    Embed(ctx context.Context, texts []string) ([][]float32, error)
    Dim() int
}
type Indexer interface {
    Upsert(ctx context.Context, docs []Document, vecs [][]float32) error
    Delete(ctx context.Context, ids []string) error
}
type Retriever interface {
    Retrieve(ctx context.Context, q Query) ([]Hit, error)            // Query{Text, Vector, Filter, TopK, Hybrid}
}
type Reranker interface {
    Rerank(ctx context.Context, query string, hits []Hit) ([]Hit, error)
}
```

- 现在 `rag` 包（kv 上的 BM25 + RRF、docx、splitter、rewrite、rerank）重构为上述接口的默认实现。
- `Pipeline`：`Loader → Transformer* → Embedder → Indexer` 的增量索引流水线，用 `durable` 跑，可中断续跑；按文档内容哈希跳过未变化的文档。
- `SearchTool(retriever, opts)`：把检索器包装成 agent 工具（已有，迁移过来）。
- 每个接口配一套契约测试：`loadertest`、`embeddertest`、`retrievertest`（召回正确性、过滤、TopK、删除后不可见、并发写）。

### 1.2 适配器（每个都是独立 module）

| 类别 | 首批适配器 |
|---|---|
| 向量库 | pgvector（已有）、Milvus、Qdrant、Elasticsearch / OpenSearch、Redis、Chroma、Weaviate |
| Embedding | OpenAI 兼容（已有，覆盖 Ollama/Gemini/OpenRouter）、Voyage、Cohere、Jina、BGE（本地 ONNX，可选） |
| Reranker | Cohere、Jina、Voyage、BGE reranker、LLM rerank |
| Loader | 文本 / Markdown / HTML、PDF（已有子模块）、DOCX（已有）、XLSX/CSV、网页（带 readability）、S3 / GCS / 本地目录、Notion、Confluence、GitHub |
| Transformer | 递归字符切分、Markdown 标题切分、代码按语法切分（tree-sitter，可选）、语义切分、去重（MinHash） |

适配器命名 `x/rag/<kind>/<name>`，版本独立；仓库根有一张兼容性表，CI 对有 Docker 镜像的向量库跑契约测试。

### 1.3 第 1 周实施边界（P4M1）

- `x/rag` 本体留在主模块：接口全部是 stdlib/schema/kv/durable/tool 上的轻量类型，主模块不引入向量库驱动；真正重的后端适配器按设计放到独立 module。
- 现有 `rag` 包采用适配器迁移而不是重写：`ComponentLoader`、`SplitTransformer`、`IndexRetriever` 暴露同一套语义。原因是 kv 索引内部拥有 embedding/混合检索，不能接受调用方预先计算的向量；`x/rag.MemoryIndexer` 提供 vector-native 默认实现。
- 向量库适配器只支持已计算向量的查询；`Query.Text` / `Hybrid` 由 kv 检索或后续 Reranker 层负责。这个边界避免在适配器内隐式选择 embedding 模型。
- Milvus 使用 RESTful v2 quick setup（varchar 主键、动态字段保存完整 Document），搜索使用 strong consistency；CI 用官方 standalone Compose 跑契约。
- 第 2 周实现边界：tree-sitter 与 BGE 本地 ONNX 在设计中本就可选，本里程碑不把它们变成主模块依赖；代码切分先用依赖为零的语法边界近似实现，BGE 可后续作为独立 ONNX 模块加入。Weaviate primitive metadata equality filter 会下推到 GraphQL where；Redis 使用 Redis 8 vector sets，Elasticsearch/OpenSearch 使用同一模块的显式 flavor。增量索引流水线仍按第 1 周已交付实现复用，不重复建设。
- 增量索引流水线提前在第 1 周交付：当前按文档粒度做 memoized durable step，优先保证崩溃语义与幂等性，不把多个文档合并成一个原子批；`Pipeline.Namespace` 必须显式标识目标索引（内容哈希缓存不能安全地跨索引共享），按 transformer 写入的 parent metadata 清理缩短文件留下的尾部 chunk，并用单调递增 generation 防止崩溃恢复重放 prune 时误删较新运行写入的 chunk。


## 2. 统一记忆（对标 CrewAI Memory、Deep Agents `/memories`）

### 2.1 现状

`memory/` 包（store + 工具 + Access 控制）、deep 的 AGENTS.md 记忆文件、`deep/longterm.go`、`StoreBackend`、`consolidate.go` 各管一块，概念重叠。

### 2.2 设计

```go
type Memory interface {
    Remember(ctx context.Context, content string, opts ...RememberOption) (Item, error)
    Recall(ctx context.Context, query string, opts ...RecallOption) ([]Item, error)
    Extract(ctx context.Context, msgs []schema.Message) ([]Item, error)   // 从对话抽取离散记忆
    Forget(ctx context.Context, ids ...string) error
}

type Item struct {
    ID         string
    Scope      string     // 层级路径：/user/42/project/alpha、/agent/reviewer
    Kind       Kind       // fact, preference, episode, procedure(skill)
    Content    string
    Categories []string
    Importance float64    // 0–1，写入时由 LLM 推断，可人工修改
    Source     Ref        // 来源线程 + 条目 ID，可追溯
    Created, LastUsed time.Time
    UseCount   int
}
```

- **存储**：建在 `kv` 上（命名空间 = scope 路径），向量检索复用阶段 4.1 的 Embedder/Retriever。
- **层级 scope**：召回只搜当前 scope 及其祖先（`/user/42/project/alpha` 会看到 `/user/42` 的偏好），提高精度和速度。
- **写入**：`Remember` 时用便宜模型推断 Kind、Categories、Importance；可关闭改为规则推断。
- **召回打分**：`score = w1·相似度 + w2·时效衰减(LastUsed) + w3·Importance + w4·log(UseCount)`，权重可配置；`depth` 参数控制是否展开相关记忆（同类别、同来源）。
- **后台整理**（durable 定时任务）：合并重复、冲突检测（新事实与旧事实矛盾时标记待确认）、按时效和使用次数遗忘、把多次成功的操作流程提炼成 skill（程序性记忆，写入 skills 目录，走阶段 5 的评测门禁）。
- **agent 接入**：`memory.Tools(m)` 提供 `memory_remember` / `memory_recall` / `memory_forget`；`memory.Inject(m, policy)` 中间件在每轮开始前按 query 自动召回并作为一个 Section 注入（阶段 3 的上下文流水线）。
- **权限**：沿用 `memory.Access`：每次调用由宿主决定能写哪些 scope、能看哪些 scope；agent 私有记忆 `/agent/<name>` 对其他 agent 不可见。
- AGENTS.md 文件继续作为"项目记忆"的只读来源，与 Memory 并存，不合并。

### 2.3 第 3 周实施边界（P4M3）

- 统一记忆以 `memory.Unified` 落地，`memory.Tools(m)` 暴露 `memory_remember` / `memory_recall` / `memory_forget`。为了承载设计的统一工具名，旧的 kind/agent 工具构造器改名为 `memory.AccessTools`；旧 `memory_write` / `memory_search` / `memory_delete` 语义和 deep 现有集成保持不变。统一记忆与旧 store 在本里程碑并存，迁移旧数据不是第 3 周范围。
- scope 权限按每次工具调用解析：`ScopeAccessResolver` 类似旧 `memory.Access`，宿主可以根据 `tool.Call` 的 principal/agent 决定读写范围。`memory.Inject` / `memory.InjectTransform` 分别是模型中间件和阶段 3 context pipeline transform；注入失败不阻塞模型调用。agent 工具和自动注入也算真实使用，会更新 `UseCount`/`LastUsed`；`Unified` 在单实例内串行化记忆元数据更新与删除，避免维护任务把已通过同一实例删除的条目写回。跨进程共享同一 kv 时，宿主仍需要按 scope 串行化整理/删除，或等待未来 kv 条件更新 API。
- `Unified.Scope` 是实例默认写入 scope。多用户或多 agent 宿主应按主体创建实例，避免 `Extract`（接口没有 scope 参数）把私密对话写入全局 `/`；`Extract` 只能记录消息 ID 到 `Source.Entry`，thread ID 需要调用方用 `RememberSource` 手工写入或后续扩展接口。
- 冲突检测按待决问题的倾向方案执行：只用推断模型标记 `Conflict`，绝不自动合并或选择胜者。重复合并只限同 scope、规范化后完全相同的内容；整理阈值可配置。
- skill 提炼通过 `SkillWriter` 交给宿主。框架只生成候选 `SkillDocument` 并用 kv marker 防止同一候选集反复提炼；是否写入 skills 目录、何时激活以及阶段 5 的评测门禁都由宿主决定，框架不会自动让生成 skill 生效。
- 向量召回复用 `kv` 的 embedder/index 配置，而不是直接把 x/rag Retriever 塞进 `Memory`：kv 已统一文本、filter 和向量排序。无 embedder 时退化为 kv 关键词排序；关闭 LLM 推断时使用确定性的规则推断。

## 3. 评测与回归

### 3.1 概念

| 概念 | 说明 |
|---|---|
| Dataset | 用例集合：输入、期望（参考答案、期望工具轨迹、期望结构化输出）、标签；存为 JSONL，可版本化 |
| Target | 被测对象：一个 agent、一个 Task、一个 flow，或任意 `func(ctx, input) (output, error)` |
| Evaluator | 打分器：返回分数（0–1）+ 理由 |
| Experiment | 一次评测运行：Dataset × Target × Evaluators × 配置（模型、prompt 版本、中间件），结果写入日志 |
| Comparison | 两个 Experiment 的逐用例对比：提升、退化、不变 |

### 3.2 API

```go
ds, _ := evals.LoadDataset("testdata/support.jsonl")
exp, _ := evals.Run(ctx, evals.Config{
    Dataset:    ds,
    Target:     evals.AgentTarget(a),
    Evaluators: []evals.Evaluator{
        evals.ExactMatch(), evals.JSONSchema(schema),
        evals.Trajectory(trajectory.Subset),        // 基于 agent 事件流重新实现 trajectory
        evals.ToolAccuracy(),
        evals.LLMJudge(judgeModel, "答案是否准确、是否引用了知识库"),
        evals.Cost(maxUSD), evals.Latency(p95),
    },
    Concurrency: 8,
    Repeats:     3,                                  // 多次运行取均值，度量不稳定性
})
fmt.Println(exp.Summary())
cmp := evals.Compare(baseline, exp)                  // 退化用例列表
```

实现边界（P4M4）：`Subset` 直接定义在 `evals` 包；`evals.Latency` 是单用例时延阈值，聚合 p50/p95 在 Experiment 摘要中，CI 可用 `gate.max_latency_ms` 检查 p95。Experiment 的可持久化记录是 JSON 文件；被测 durable agent 自身的执行事实仍写在 thread log，首版不新增全局 experiment log entry 类型。

### 3.3 回归用例从线上来

- `threads3 evals capture <thread> [--entry <id>]`：把一个真实线程（或其中一段）变成 Dataset 用例：输入取自日志，期望默认取当时的输出，可以人工改。
- `dev` 工作台的线程视图加"加入数据集"按钮。
- 失败线程（错误、用户差评、审批被拒）自动进入候选池，人工确认后入库。

实现边界（P4M4）：dev UI 的“加入数据集”下载与 CLI 相同的候选 JSONL，要求人工审查后提交；首版没有服务端候选池或自动质量信号管道。首版 Dataset 输入是单字符串，因此 capture 只把选中位置前最近一轮用户文本作为输入，不把更早的多轮上下文编码进用例；需要完整上下文的用例应由人工编辑或后续 Dataset schema 支持。

### 3.4 离线回放

- **模型录制回放**：`model.Record(m, dir)` 录制 provider HTTP（基于现有 `model.CaptureDo`，脱敏），`model.Replay(dir)` 离线回放；请求不匹配时报错并显示差异。适合把评测和 agent 测试放进 CI，不花钱、结果确定。
- **工具桩**：`evals.StubTools(map[name]func)`，评测时替换有副作用的工具。

实现边界（P4M4）：录制带同时保存规范化 threads3 请求/事件流和脱敏后的 provider HTTP 审计记录；回放使用规范化响应，因此可跨 provider 离线重放。首版不按 provider 私有 wire 格式重新解析原始 HTTP；请求不匹配时仍输出 canonical diff。

### 3.5 模拟用户

`evals.SimulatedUser(model, persona, goal, maxTurns)`：用一个模型扮演用户进行多轮对话，直到目标达成或轮数用完；评估多轮任务的完成率。

### 3.6 CI 门禁

```yaml
# .threads3/evals.yaml
suites:
  - dataset: testdata/support.jsonl
    target: support-agent
    evaluators: [trajectory, llm_judge, cost]
    gate: {min_score: 0.85, max_regressions: 0, max_cost_usd: 2.0}
```

`threads3 evals ci` 读取配置，跑完输出 JUnit XML 和 Markdown 摘要（可贴到 PR 评论），不达标返回非零退出码。

实现边界（P4M4）：CLI 无法凭空构造应用内 Go agent，因此配置里的 `target` 是受信 shell 命令（输入进 stdin、答案出 stdout；需要成本/结构化输出时输出 JSON `evals.Result`）；`support-agent` 这类命名目标由宿主在命令里自行启动。Go API 仍可直接传 `AgentTarget`、Task/flow 包装或任意函数。

## 4. 测试策略

- 组件：契约套件 + Docker 化向量库的集成测试（CI 矩阵）；增量索引的崩溃续跑测试。
- 记忆：召回打分的确定性测试（固定 embedding）；scope 隔离测试；整理任务的合并/冲突/遗忘用例。
- 评测：Evaluator 单测；Experiment 结果可重放；录制回放的匹配与差异输出；CI 门禁退出码。

## 5. 里程碑

| 周 | 交付 |
|---|---|
| 1 | 组件接口 + 契约套件 + 现有 rag 迁移；pgvector、Qdrant、Milvus |
| 2 | 其余向量库、Embedding、Reranker、Loader 首批；增量索引流水线 |
| 3 | 统一记忆（Remember/Recall/Extract、scope、打分、整理任务、工具与注入中间件） |
| 4 | 评测（Dataset、Evaluator、Experiment、Compare、capture、录制回放、模拟用户、CI 门禁） |

## 6. 风险与待决问题

| 风险 / 问题 | 应对 |
|---|---|
| 适配器数量多、维护成本高 | 契约测试兜底；明确"官方维护"和"社区维护"两档 |
| LLM 推断写入成本 | 可关闭；批量推断；只对 Importance 不确定的条目调用 |
| LLM-as-judge 不稳定 | Repeats 取均值、报告方差；评审 prompt 版本化 |
| 待决：Dataset 是否要支持远程存储（S3、HF datasets） | 倾向用 Loader 机制支持，首版只做本地 JSONL |
| 待决：记忆冲突是否自动解决 | 倾向只标记、交给人或 agent 下一轮确认 |
