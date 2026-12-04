# 阶段 1：核心重写（`log` / `durable` / `agent` / `deep`）

状态：设计稿。`ext`（扩展系统与事件词汇表）已单独成文，见 [design-ext.md](../design-ext.md)。本阶段工期估计 4–6 周。

## 1. 背景与问题

当前核心同时维护三套执行模型和五套存储抽象，每加一个能力都要在各处各实现一遍：

| 问题 | 现状 | 代价 |
|---|---|---|
| 执行模型 | `kernel`（Pregel 状态图）、`agentkit` session loop（`sloop*.go`）、`graph/` + `kernelgraph`（声明式工作流） | agent 名义上编译成 kernel 图，实际跑在 sloop 上，`Graph()` 只剩拓扑，`GetState`/`History` 报 `ErrNoCheckpoints` |
| 存储 | `checkpoint.Saver`、`store.Store`/`KernelTx`、`session.Store`、`kvstore.Store`、`memory` stores，另有 `ModelLog`、`WithSessionLog` 两条旁路 | 两种恢复语义，三处 SQL 方言适配 |
| 中间件 | 9 种 hook 接口，外加 Phase/Placement/Stack/FailMode/Restrict 治理链 | 每个 hook 都是一个 checkpoint 节点，心智负担重 |
| 持久原语 | `Journal`、`BeginEffect`/`Reconcile`、`RunTask`、函数式 `NewEntrypoint/NewTask` | 四套机制表达同一件事：已完成的工作不重做 |

## 2. 目标与非目标

目标：

1. 只用一个原语承载持久化：每个线程一份**追加式事件日志**（`log`）。
2. 只用一套执行模型：**持久执行**（`durable`）——普通 Go 函数加上 `Step`/`Await`/`Effect`/`Go`，靠重放恢复。
3. agent 循环是框架写好的一个 durable 函数；中间件只有一个洋葱接口。
4. `deep` 变成一个预设：一组 tools 加中间件，用一个 `Config` 结构体配置。
5. 保留现有语义保证：工具调用恰好一次、副作用结果未知时暂停对账、人工审批、分支与 fork、崩溃恢复。

非目标：

- 不在本阶段做服务端、调试器 UI（阶段 2）、组件生态（阶段 4）。
- 不追求与 LangGraph API 一一对应；状态图作为可选的 `flow` 语法糖保留。

## 3. 目标架构

```
deep      预设：Config → agent.Config（planning、files、subagents、skills、memory、summarization）
  │
agent     循环 + Middleware{WrapModel, WrapTool} + State[T] + 事件流
  │
durable   Run / Step / Await / Effect / Go / Child / Version，重放恢复
  │
log       每线程一份追加日志：条目类型注册、分支、写租约、快照、迁移
kv        长期 KV（原 kernel/kvstore），独立于线程
ext       扩展系统（已完成原型），横切各层
flow      可选：StateGraph 编译成 durable 调用
```

依赖方向严格自下而上，由 `internal/layering` 固定：`log` 只依赖 `schema` 和 `model`；`durable` 只依赖 `log`；`agent` 依赖 `durable`、`model`、`tool`；`deep` 依赖 `agent`；`flow` 依赖 `durable`，不依赖 `agent`。

## 4. `log`：追加式事件日志

由现在的 `session` 包演进而来（保留其 JSONL / SQL / 内存三种存储、写租约、迁移和 `sessiontest` 契约），改名为 `log` 并成为唯一的线程存储。

### 4.1 数据模型

```go
type Entry struct {
    ID     string          // 16 hex，或调用方给定 [A-Za-z0-9_-]{1,64}
    Parent string          // 树结构：同一文件内多分支
    Seq    int64           // 日志偏移，连续
    Time   time.Time
    Type   string          // 内置或命名空间化的扩展类型
    Data   json.RawMessage // 由注册的类型校验
}
```

内置条目类型分三组：

| 组 | 类型 | 说明 |
|---|---|---|
| 对话 | `message`、`injected`、`system`、`model`、`compaction`、`context_edit`、`branch_summary`、`label` | 现有 session 类型，模型上下文由 `BuildView` 纯投影得出 |
| 执行 | `step`、`go`、`await`、`resume`、`effect`、`reconcile`、`child`、`version`、`snapshot` | `durable` 的记录，取代 `agentkit.*` 调度记录和 kernel checkpoint |
| 运营 | `turn_start`、`turn_end`、`usage`、`tool_dispatch` | 计费、审计、中断检测 |

扩展通过 `ext.SessionEvent` 注册自己的条目类型（已实现）。

### 4.2 接口

M1 保持现有 `session` 接口不变，只改包名（`session` 保留为类型别名门面），避免在同一步同时重写所有调用方：

```go
type Store interface {
    Create(ctx context.Context, h Header) (Handle, error)
    Open(ctx context.Context, id string, mode Access) (Handle, error) // ReadWrite 取得写所有权
    Stat(ctx context.Context, id string) (Info, error)
    List(ctx context.Context) ([]Info, error)
    Delete(ctx context.Context, id string) error
}

type Handle interface {
    Header() Header
    Access() Access
    Len() int64
    Read(ctx context.Context, from int64, n int) ([]Entry, error)
    Leaf() string
    SetLeaf(id string) error
    Append(ctx context.Context, es ...Entry) ([]Entry, error) // 全有或全无，校验类型与引用
    Flush(ctx context.Context) error                           // 持久化屏障
    Close() error
}

func Fork(ctx context.Context, dst Store, src Handle, at string, h Header) (Handle, error)
```

`ListQuery`、迭代器式 Reader 和 Reader/Writer 接口拆分不是 M1 的必要条件；如果后面确实需要，再作为独立 API 演进提出。

执行条目的 payload 在 M1 固定为：

| 类型 | payload | 引用约束 |
|---|---|---|
| `step` | `{key, result | error}` | 无（重放时按 key 索引） |
| `go` | `{key}` | 无；记录并发作用域的声明位置，使结构重命名能在子工作执行前拒绝 |
| `await` | `{key, prompt?}` | key 在本分支唯一 |
| `resume` | `{key, value}` | key 必须是本分支之前未答复的 `await` |
| `effect` | `{key, phase: started \| finished, info?, result? \| error?}` | `finished` 必须对应本分支之前未完成、且之后未被 reconcile 的 `started`（rerun 后要重新写 started） |
| `reconcile` | `{key, verdict: applied \| rerun, result?, note?}` | key 必须是本分支仍未知的 `effect` |
| `child` | `{key, thread}` | 无；结果仍写入 `step` |
| `version` | `{change_id, min, max, version}` | `min ≤ version ≤ max`；Go 绑定叫 `VersionChange`，避免和格式版本常量 `Version` 冲突 |
| `snapshot` | `{commit, state}` | `commit ≥ 0`，`state` 必须是 JSON object；内容归 `durable` 解释 |

关键约束（沿用并强化 session 现有规则）：

- **单写者**：写句柄就是线程锁。SQL 存储用租约行（默认 TTL 30s，TTL/3 续约），每次 Append/Flush 在事务内复查租约，被接管后报 `ErrOwnershipLost`，读不受影响。
- **撕裂写**：只有未终止的最后一行算撕裂尾，读者跳过、写者截断；其余坏行是 `ErrCorrupt`。
- **快照**：`durable` 每 N 次提交（默认 16）写一条 `snapshot`，和该次提交同批写入；冷启动从最近快照往后重放。
- **加密**：`WithSQLKey` 的 AES-256-GCM 落盘加密保留，类型、ID、结构保持明文以便校验和分支。
- **格式版本**：`formatVersion` 继续递增，读者内存迁移，写者发布新一代文件。

### 4.3 合并的旧抽象

| 旧 | 去向 |
|---|---|
| `session.Store` | 改名 `log.Store`，接口基本不变 |
| `kernel/checkpoint.Saver` + `storesaver` | 删除；`flow` 状态图的步骤结果也写成 `step` 条目 |
| `store.KernelStore` / `KernelTx` | 删除；`store.Tx` 里 Runs/Approvals/Requests/Manifests 等业务表移到 runtime 仓库 |
| `agentkit.WithModelLog`、`WithSessionLog` | 合并成 `agent.WithRequestLog(true)`：在同一份日志里记录完整请求 |
| `kernel/kvstore` | 改名 `kv`，接口不变 |

## 5. `durable`：持久执行

### 5.1 API

```go
// Run 在线程 thread 上执行 fn；线程已存在时从日志重放并继续。
func Run[Out any](ctx context.Context, st log.Store, thread string,
    fn func(Ctx) (Out, error), opts ...RunOption) (Result[Out], error)

// Step 执行一次并把结果写入日志；重放时直接返回记录的结果。
func Step[T any](c Ctx, name string, fn func(context.Context) (T, error), opts ...StepOption) (T, error)

// StepEntries 与 Step 相同，但 fn 还返回一批会话条目；这些条目在 step 记录之前、
// 同一个全有或全无批次里提交。agent 用它保证模型回复、工具结果等对话事实与
// 记忆化记录原子生效。条目在 fn 返回错误时丢弃；Cache 与 StepEntries 不兼容。
func StepEntries[T any](c Ctx, name string, fn func(context.Context) (T, []log.Entry, error), opts ...StepOption) (T, error)

// Await 暂停等待外部输入（人工审批、回调）；Run 返回 Paused，Resume 后继续。
func Await[T any](c Ctx, key string, prompt any) (T, error)

// Effect 包装非幂等副作用：先写 effect(started)，结束写结果。
// 崩溃后发现只有 started 没有结果时，线程以 OutcomeUnknown 暂停，只接受 Reconcile 答复。
func Effect[T any](c Ctx, name string, info any, fn func(context.Context) (T, error)) (T, error)

// Go 并发执行；key 在调用时按声明顺序确定，所以重放是确定的。
func Go[T any](c Ctx, name string, fn func(Ctx) (T, error)) Future[T]

// Child 在子线程上运行另一个 durable 函数（子 agent、子工作流），子线程可单独恢复和审批。
func Child[T any](c Ctx, name string, thread string, fn func(Ctx) (T, error)) (T, error)

// Version 让代码升级时老线程走老路径（Temporal 的 GetVersion）。
func Version(c Ctx, changeID string, min, max int) int

func Resume(ctx context.Context, st log.Store, thread string, answers map[string]any) error
func Reconcile(ctx context.Context, st log.Store, thread string, key string, v Verdict) error
```

`StepOption`：`Retry(policy)`、`Timeout(d)`、`Cache(ttl, key)`。没有完成记录的 `Step` 崩溃后本来就只能重跑，所以设计稿中的 `Idempotent()` 是冗余 API，M2 删除；幂等操作用 `Step`，非幂等副作用必须用 `Effect`。`Cache` 是进程内、按调用方显式命名空间的全局缓存，只缓存成功结果；权威记录仍是线程日志。`StepEntries` 是 M3 增补：agent 的模型回复和工具结果必须与会话条目原子提交，否则崩溃后会出现“步骤已记录但对话事实丢失”或相反的撕裂状态；它不能搭配 `Cache`，因为进程内缓存命中无法重建该批条目。

实现补充（M2 固定）：`Effect` 的 `info` 是任意可 JSON 编码值；`Result` 区分 `Done`、`Paused`、`OutcomeUnknown`，并返回结构化 `Pending`；`RunOption` 固定为 `WithDurability`、`WithMultitask`、`WithMaxConcurrency`、`WithSnapshotEvery`（默认每 16 次提交写快照）；`Await` 重放时逐字节校验 prompt；`Version` 对老线程永久固定第一次记录的版本；在代码升级后才首次遇到某个 change 的老线程视为早于该变更，选择 `min`，本次运行开始时仍为空的新线程选择 `max`；因为无记录的暂停线程无法和升级前老线程区分，要求新线程走 `max` 的 version gate 必须放在第一个可能暂停的位置之前。

### 5.2 重放算法

1. 打开写句柄（拿到线程锁），从最近 `snapshot` 开始读当前分支。
2. 建立索引：步骤键 → 记录。步骤键 = `父作用域/名字#序号`，序号按同一作用域内 `Step`/`Go`/`Effect`/`Child` 的声明顺序递增；`Go` 在调用时同步分配键并写 `go` 条目。操作名不得含 `/` 或 `#`，否则作用域位置无法无歧义解析。
3. 重新执行 `fn`。遇到 `Step`：
   - 有记录：直接返回记录的值或错误（错误以 `*durable.Error` 形式恢复（保留原 Go 类型名和消息；首次执行仍返回原错误））。
   - 无记录：执行，然后 Append `step` 条目；`DurabilitySync` 下立即 Flush。
4. 遇到 `Await`：有 `resume` 记录就返回答复；否则写 `await` 条目，`Run` 返回 `Paused{Pending}`。
5. 遇到 `Effect`：先写 `effect{started}` 并 Flush，再执行；重放时发现只有 started，就暂停为 `OutcomeUnknown`。
6. **非确定性检测**：重放时同一声明位置出现的操作名或类型和记录不一致，在执行该操作前报 `ErrNondeterministic`，指出第一个不一致的位置；纯追加到末尾的新操作仍然允许，结构性变更应用 `Version` 保护。

确定性约束（写进文档并由 `durabletest` 检查）：两个 `Step` 之间不得读时钟、随机数、外部 I/O；要用就包进 `Step` 或用 `durable.Now(c)` / `durable.Rand(c)`（结果记日志）。

### 5.3 持久化级别

沿用现有 `Sync`（默认，每个结果立即 Flush）、`Async`（后台写，首个错误让后续写和本次调用失败）、`Exit`（结束时一次写）。`Effect` 的 started 标记永远同步写。

### 5.4 与旧机制的对应

| 旧 | 新 |
|---|---|
| kernel 节点 / superstep | `Step`；并行 = `Go` |
| `Interrupt` / `InterruptFor` / `Resume` / `ResumeEach` | `Await(key)` / `Resume(answers)`（只保留按 key 匹配，删除按顺序匹配） |
| `Journal("call:<id>")` | `Step` |
| `BeginEffect` / `Reconcile` / `KindOutcomeUnknown` | `Effect` / `Reconcile` / `OutcomeUnknown` |
| `NewEntrypoint` / `NewTask` / `Previous` | `Run` / `Step`；`Previous` 删除，因为同一 durable 线程完成后只会重放同一结果，不存在 kernel 式“下一次独立调用” |
| 子图、子 agent 线程 `<thread>/task/<call>` | `Child` |
| node cache | `StepOption Cache` |
| `WithMultitask(Enqueue/Reject)` | `RunOption Multitask`（基于写租约） |

## 6. `agent`：循环与中间件

### 6.1 循环（框架内置的 durable 函数）

```go
// agent 线程是一条持续存活 durable 执行：回答完一轮后不结束，而是 Await
// 下一次用户输入。这样同一个线程可以接受多轮输入；如果直接 return，durable
// 完成后重跑只会重放同一个结果，无法再追加新输入（M3 对原设计的修正）。
func (a *Agent) loop(c durable.Ctx, in Input) (*Result, error) {
    messages := in.Messages
    for inputNo := 0; ; inputNo++ {
        a.appendInput(c, messages)                   // StepEntries：输入消息与 input 记录原子提交
        for turn := 0; ; turn++ {
            resp, err := durable.StepEntries(c, "model", func(ctx context.Context) (*ModelResponse, []log.Entry, error) {
                req := a.buildRequest(ctx)           // 在步骤体内从日志投影上下文；重放不会读到未来条目
                resp, err := a.modelChain(ctx, req)  // 经过所有 WrapModel
                if err != nil { return nil, nil, err }
                return resp, []log.Entry{messageEntry(resp.Message)}, nil
            })
            if err != nil { return nil, err }
            calls := resp.ToolCalls()
            if len(calls) == 0 || resp.End { break }
            futs := make([]durable.Future[tool.Result], len(calls))
            for i, call := range calls {
                futs[i] = durable.Go(c, "tool", func(c durable.Ctx) (tool.Result, error) {
                    return a.toolChain(c, call)      // 经过所有 WrapTool；非幂等工具走 Effect
                })
            }
            a.appendResults(c, futs)                 // 结果按调用顺序用 StepEntries 写成 message 条目
        }
        messages, err = durable.Await[[]schema.Message](c, inputKey(inputNo), InputPrompt{})
        if err != nil { return nil, err }
    }
}
```

### 6.2 中间件

```go
type ModelHandler func(ctx context.Context, req *ModelRequest) (*ModelResponse, error)
type ToolHandler  func(c durable.Ctx, call *ToolCall) (tool.Result, error)

type Middleware interface {
    Name() string
}
type ModelWrapper interface{ WrapModel(next ModelHandler) ModelHandler }
type ToolWrapper  interface{ WrapTool(next ToolHandler) ToolHandler }
type ToolProvider interface{ Tools() []tool.Tool }
type PromptProvider interface{ Prompt(v View) string }
```

- 执行顺序就是 slice 顺序（洋葱：先注册的在最外层）。
- 旧的 before/after hook 变成只在 `next` 前后做事的 wrapper；提供 `agent.Before(name, fn)`、`agent.After(name, fn)` 适配函数，方便迁移。
- **审批** = 一个调用 `durable.Await` 的 `WrapTool`；**权限策略**、**PreToolUse hook**、**ext 的 tool/before** 都是 `WrapTool`。
- 删除 Phase/Placement/Stack/FailMode/Restrict/ChainInfo/LintChain，搬到 runtime 仓库（多租户平台才需要）。
- `mwtest` 保留并简化：每个 wrapper 在固定用例上跑两遍，结果必须一致，且不得原地修改请求。

### 6.3 状态与上下文

- 对话历史就是日志里的 `message` 条目，`BuildView` 投影出模型请求（复用 session 的 Pi 语义：压缩、上下文编辑、分支摘要）。
- 自定义状态：`agent.State[T](name)` 存成命名空间化条目，`Get(view)` / `Set(c, v)`，替代 kernel channel 和 reducer。
- 结构化输出：`agent.Output[T]()` 保留 tool strategy 和 provider strategy。
- Steering：`Agent.Steer(thread, msgs...)` 写入日志里的 `inbox` 条目，循环在每次模型调用前取用，替代 `SteerQueue`。

### 6.4 事件流

`Agent.Stream(ctx, thread, in) iter.Seq2[Event, error]`：持久事件来自日志尾部，增量 token、工具参数增量是临时事件。子 agent 的事件带 `Path` 和 `Tasks` 合并进父流（保留现有 `Forward` 语义）。

## 7. `deep`：预设

```go
type Config struct {
    Name, SystemPrompt string
    Model              model.Model
    Tools              []tool.Tool
    Middleware         []agent.Middleware
    Files              FilesConfig       // Backend、Tools、Dialect、Permissions、BinaryOffload
    SubAgents          SubAgentsConfig   // Agents、Async、GeneralPurpose(*bool)、Runner、MaxRunning
    Skills             SkillsConfig      // Dirs、Tools、Resolver
    Memory             MemoryConfig      // AGENTS.md 文件、长期记忆 kv
    Approval           ApprovalConfig    // InterruptOn、Configs
    Context            ContextConfig     // Summarization、Compaction、PromptCaching
    Persistence        PersistenceConfig // Store、Durability、Multitask、RequestLog
    MCP                []mcp.ServerConfig
    Extensions         *ext.Host
    Profiles           *Profiles
}
func New(cfg Config) (*Agent, error)
func Open(spec string, cfg Config) (*Agent, error)
```

现有 33 个 `With*` option 一一映射到上述字段，迁移期保留 `With*` 作为构造 `Config` 的薄包装，一个版本后删除。

## 8. 可选的 `flow`

`flow.StateGraph[S]` 保留现在的类型化状态图写法（`AddNode`、`AddEdge`、`AddConditionalEdges`、`AddSend`、reducer tag），`Compile` 产出一个 durable 函数：每个 superstep 的每个任务是一个 `Step`，fan-out 是 `Go`，`Interrupt` 是 `Await`。`kernel/inspect` 改成基于日志的通用调试器（阶段 2 的 `dev`）。

## 9. 包级映射

| 旧包 | 新位置 | 处理 |
|---|---|---|
| `session` | `log` | 改名、扩展执行条目类型 |
| `kernel` | `durable` + `flow` | Pregel 循环删除，状态图 API 迁到 `flow` |
| `kernel/checkpoint`、`store/kernelsql`、`kernel/checkpoint/sqlite` | — | 删除 |
| `kernel/kvstore` | `kv` | 改名 |
| `agentkit` | `agent` | 重写循环；`prebuilt` 按阶段 4 拆到 `x/mw` |
| `agentkit/agenttest`、`mwtest`、`trajectory` | `agent/agenttest` 等 | 保留 |
| `deep` | `deep` | 改为 Config 预设 |
| `graph/`、`graph/kernelgraph` | runtime 仓库 | 搬走 |
| `store` | `log`/`kv` 的 SQL 实现 + runtime | 拆分 |

## 10. 迁移计划

| 步骤 | 内容 | 兼容措施 |
|---|---|---|
| M1 | `log` 落地（session 改名 + 执行条目类型），`logtest` 契约 | `session` 保留为类型别名 |
| M2 | `durable` 实现 + `durabletest`（每次 Append 处注入崩溃、确定性检查） | 无 |
| M3 | `agent` 循环 + 中间件；`agentkit` 变成转调 `agent` 的门面 | agentkit 的 hook 通过适配器继续可用 |
| M4 | `deep` Config 化；`With*` 薄包装 | 旧调用方式编译通过 |
| M5 | `flow` + 数据迁移工具 `threads3 migrate`：session v1 日志 → log v2；kernel checkpoint 线程 → flow 线程（只迁最新状态） | 迁移工具幂等、可重复执行 |
| M6 | 删除 `kernel`、`checkpoint`、`agentkit` 门面；更新 `api/*.txt`、`docs/migration.md` | 发布 0.5.0（破坏性） |

## 11. 测试策略

- **契约套件**：`logtest.Run`（沿用 sessiontest 全部用例 + 执行条目引用检查），`durabletest.Run`（崩溃注入：每次 Append 后杀掉重启，验证副作用恰好一次、结果一致）。
- **确定性模糊测试**：随机生成 Step/Go/Await 程序，重放结果必须逐字节相同。
- **语义回归**：把现有 agentkit/deep 测试（HITL 每个调用只跑一次、outcome unknown 对账、子 agent 嵌套审批、steering 不丢不重）移植到新 API，全部通过才能删旧代码。
- **基准**：沿用 `tools/bench` 的 Fanout 和 LongThread，目标是持久化模式每轮开销不高于现在的 session log 路径（约 0.45 ms/turn on SQLite）。

## 12. 里程碑

| 周 | 交付 |
|---|---|
| 1 | `log` 改名 + 执行条目 + `logtest` |
| 2 | `durable` 核心（Step/Await/Effect/Go）+ 崩溃注入测试 |
| 3 | `Child`、`Version`、快照、非确定性检测 |
| 4 | `agent` 循环 + 中间件 + 移植 agentkit 语义测试 |
| 5 | `deep` Config 化 + `flow` |
| 6 | 迁移工具、删除旧包、文档和 API pin |

## 13. 风险与待决问题

| 风险 / 问题 | 应对 |
|---|---|
| 用户工作流写了非确定性代码 | 非确定性检测 + `durable.Now/Rand` + 文档；agent 循环由框架保证 |
| 大线程重放慢 | 快照 + 投影缓存；基准门禁 |
| 删除 kernel 失去 LangGraph 对标叙事 | `flow` 保留状态图写法；定位改为"Go 原生持久 agent 运行时" |
| runtime 仓库依赖被删的包 | M3–M5 期间保留门面，与 runtime 同步迁移 |
| 待决：`Await` 是否允许带超时自动答复 | 倾向支持 `AwaitTimeout(d, default)`，阶段 2 定 |
| 待决：`Go` 的并发上限放在哪一层 | 倾向 `RunOption MaxConcurrency` + agent 的 `MaxParallelTools`；M2 固定为：设置 cap 时嵌套 `Go` 在声明它的 worker 内串行执行，避免 worker 等子任务时自我死锁 |
