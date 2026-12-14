# 阶段 1：核心重写（`log` / `durable` / `agent` / `deep`）

状态：设计稿。`ext`（扩展系统与事件词汇表）已单独成文，见 [design-ext.md](../design-ext.md)。本阶段工期估计 4–6 周。

## 1. 背景与问题

当前核心同时维护三套执行模型和五套存储抽象，每加一个能力都要在各处各实现一遍：

| 问题 | 现状 | 代价 |
|---|---|---|
| 执行模型 | `kernel`（Pregel 状态图）、`agentkit` session loop（`sloop*.go`）、`graph/` + `kernelgraph`（声明式工作流） | agent 名义上编译成 kernel 图，实际跑在 sloop 上，`Graph()` 只剩拓扑，`GetState`/`History` 报 `ErrNoCheckpoints` |
| 存储 | `checkpoint.Saver`、`store.Store`/`KVTx`、`session.Store`、`kv.Store`、`memory` stores，另有 `ModelLog`、`WithSessionLog` 两条旁路 | 两种恢复语义，三处 SQL 方言适配 |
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
kv        长期 KV（原 kv），独立于线程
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
| `resume` | `{key, value}` | key 必须对应本分支之前的 `await`；重复写入同一 JSON 值的恢复重试是无操作，冲突值或未答复 key 仍拒绝 |
| `effect` | `{key, phase: started \| finished, info?, result? \| error?}` | `finished` 必须对应本分支之前未完成、且之后未被 reconcile 的 `started`（rerun 后要重新写 started） |
| `reconcile` | `{key, verdict: applied \| rerun, result?, note?, write_id?}` | key 必须是本分支仍未知的 `effect`；`write_id` 用于 at-least-once 队列按逻辑写入去重 |
| `child` | `{key, thread}` | 无；结果仍写入 `step` |
| `version` | `{change_id, min, max, version}` | `min ≤ version ≤ max`；Go 绑定叫 `VersionChange`，避免和格式版本常量 `Version` 冲突 |
| `snapshot` | `{commit, state}` | `commit ≥ 0`，`state` 必须是 JSON object；内容归 `durable` 解释（当前为自上次快照以来的执行条目增量链） |

关键约束（沿用并强化 session 现有规则）：

- **单写者**：写句柄就是线程锁。SQL 存储用租约行（默认 TTL 30s，TTL/3 续约），每次 Append/Flush 在事务内复查租约，被接管后报 `ErrOwnershipLost`，读不受影响。
- **撕裂写**：只有未终止的最后一行算撕裂尾，读者跳过、写者截断；其余坏行是 `ErrCorrupt`。
- **快照**：`durable` 每 N 次提交（默认 16）写一条 `snapshot`，和该次提交同批写入。实现时修正为增量快照：`state.entries` 只携带自上一快照以来的执行条目并形成链，避免每次快照重写全量历史导致写入随历史平方增长；冷启动沿快照链重建后，从最近快照往后重放。
- **加密**：`WithSQLKey` 的 AES-256-GCM 落盘加密保留，类型、ID、结构保持明文以便校验和分支。
- **格式版本**：`formatVersion` 继续递增，读者内存迁移，写者发布新一代文件。

### 4.3 合并的旧抽象

| 旧 | 去向 |
|---|---|
| `session.Store` | 改名 `log.Store`，接口基本不变 |
| `kernel/checkpoint.Saver` + `storesaver` | 删除；`flow` 状态图的步骤结果也写成 `step` 条目 |
| `store.KVStore` / `KVTx` | 删除；`store.Tx` 里 Runs/Approvals/Requests/Manifests 等业务表移到 runtime 仓库 |
| `agentkit.WithModelLog`、`WithSessionLog` | 合并成 `agent.WithRequestLog(true)`：在同一份日志里记录完整请求 |
| `kv` | 改名 `kv`，接口不变 |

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

// System 把错误标记为基础设施失败；这类错误不记忆化。Step 之后 Run/Continue 会重试；已开始 Effect 保持 outcome-unknown，等待对账。
func System(err error) error
// IsSystemError 区分基础设施/重放错误和工作流结果错误；兼容适配器必须把前者继续向上中止，不能转成业务工具错误。
func IsSystemError(err error) bool
```

`StepOption`：`Retry(policy)`、`Timeout(d)`、`Cache(ttl, key)`。没有完成记录的 `Step` 崩溃后本来就只能重跑，所以设计稿中的 `Idempotent()` 是冗余 API，M2 删除；幂等操作用 `Step`，非幂等副作用必须用 `Effect`。模型限流、provider 暂不可用等外部基础设施错误由 agent 包成 `durable.System`（M3a 增补），不记忆化为工作流结果，`Continue` 在 provider 恢复后重试；业务错误仍按 step outcome 记忆化。`Cache` 是进程内、按调用方显式命名空间的全局缓存，只缓存成功结果；权威记录仍是线程日志。`Config.RequestLog` 为真时，每次成功 model 调用的完整 innermost 请求/回复以 `agent.model_exchange` 条目写入同一日志（调试选项，失败调用不复制部分响应）。`StepEntries` 是 M3 增补：agent 的模型回复和工具结果必须与会话条目原子提交，否则崩溃后会出现“步骤已记录但对话事实丢失”或相反的撕裂状态；它不能搭配 `Cache`，因为进程内缓存命中无法重建该批条目。M3b 进一步明确：`Step` 回调收到以该 step key 为作用域的 durable context，回调内声明的嵌套 `Step`/`Effect`/`Go` 使用该子作用域；父 step 重放命中时整棵子操作树视为已覆盖。因此兼容层可以把一个 kernel task 作为记忆化单元，同时让内部工具副作用仍保留独立的恰好一次/outcome-unknown 记录。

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
type ToolOutcome struct {
    Result  tool.Result
    Entries []log.Entry // 与 Result 同一原子批次提交
}
type ToolHandler func(c durable.Ctx, call *ToolCall) (ToolOutcome, error)

type PromptContext struct {
    Context context.Context
    Thread  string
    View    log.View
    Entries []log.Entry // 当前分支路径，供 agent.State 投影
}

type Middleware interface {
    Name() string
}
type ModelWrapper interface{ WrapModel(next ModelHandler) ModelHandler }
type ToolWrapper  interface{ WrapTool(next ToolHandler) ToolHandler }
type ToolProvider interface{ Tools() []tool.Tool }
type PromptProvider interface{ Prompt(PromptContext) string }
```

- 执行顺序就是 slice 顺序（洋葱：先注册的在最外层）。
- 旧的 before/after hook 变成只在 `next` 前后做事的 wrapper；提供 `agent.Before(name, fn)`、`agent.After(name, fn)` 适配函数，方便迁移。
- **审批** = 一个调用 `durable.Await` 的 `WrapTool`；**权限策略**、**PreToolUse hook**、**ext 的 tool/before** 都是 `WrapTool`。
- 删除 Phase/Placement/Stack/FailMode/Restrict/ChainInfo/LintChain，搬到 runtime 仓库（多租户平台才需要）。
- `agent/mwtest` 保留并简化：每个 wrapper 在固定用例上跑两遍，结果必须一致，且不得原地修改请求或工具调用。`Before`/`After` 是观察型适配器，会在 model 和 tool 两条链的 `next` 前后运行（不能改请求）；需要改请求时直接写 `WrapModel` 并传递副本。agentkit 丰富 hook 的语义适配器属于 M3b。

### 6.3 状态与上下文

- 对话历史就是日志里的 `message` 条目，`BuildView` 投影出模型请求（复用 session 的 Pi 语义：压缩、上下文编辑、分支摘要）。请求构造发生在 model `StepEntries` 的步骤体内，避免重放时读到未来条目。
- 自定义状态：`agent.NewState[T](name)` 存成命名空间化的 `agent.state` 条目，`Set(c, v)` 通过 `StepEntries` 原子提交，`Get(path)` 从当前分支路径取最新值。工具中间件要随工具结果原子更新状态时，用 `State.Entry(v)` 编码条目并放进 `ToolOutcome.Entries`；核心在 `tool-results` 批次里把结果和这些条目一起提交。`PromptContext.Entries` 给动态 prompt 同一条分支路径，避免它只能看到 `log.View` 的对话投影。原稿的 `State[T](name)`/`Get(view)` 不可直接实现：Go 不能同时拥有泛型类型和同名构造函数，且 `log.View` 不含自定义条目；因此 M3 固定为显式 API，M6a 补齐这两个 deep 迁移必需的原语。
- `MaxTurns` 达到上限时暂停为 `TurnLimitPrompt` 的布尔 Await：true 用新的 turn 预算继续当前输入，false 放弃当前输入并进入下一次输入等待；不能把一个持久线程永久卡在根错误上。
- 结构化输出：`Config.Output` + `agent.Output[T](result)`。工具有余时使用 tool strategy（合成 `final_answer` 工具，必须单独调用一次）；没有业务工具且模型声明 `StructuredOutput` 时使用 provider strategy（`ResponseFormat`）。两种策略都接受符合 schema 的纯 JSON 文本；不合规回复会写入一条请求重试的用户提醒，直到产出或达到 MaxTurns。
- Steering：`Agent.Steer(thread, msgs...)` 写入 `agent.inbox` 条目。线程停在输入 `Await` 时，Steer 直接把它作为下一轮输入答复；停在回合中间（例如审批）时写入 inbox。下一个 model step 在步骤体内扫描 inbox，把未消费消息复制成普通 user `message`，复制件和 assistant 回复在同一个 `StepEntries` 批次提交；model 调用失败则复制件丢弃，因此不丢不重。复制件排在未决工具结果之后，避免破坏 tool_use/tool_result 邻接。非空 `Message.ID` 是 active branch 内的 steering 幂等身份：相同 role/content 的传输重试是 no-op，冲突复用返回 state conflict，因此 HTTP 客户端在 outcome-unknown 后可以安全重试；空 ID 保留旧的非幂等行为。线程正在运行时默认因写租约拒绝，`MultitaskEnqueue` 下等待它暂停。

### 6.4 事件流

`Agent.Stream(ctx, thread, in) iter.Seq2[Event, error]`：提交到日志的 `message` 条目是持久事件；增量 token、工具参数增量是同一进程内的临时事件（重放已完成步骤时不会重复产生）；流末尾给出本轮 `Result`。子 agent 的事件合并和 `Path`/`Tasks` 语义随 M4 的 sub-agent 预设一起落地。

## 7. `deep`：预设

```go
type Config struct {
    Name, SystemPrompt string
    Model              model.Model
    Tools              []tool.Tool
    Middleware         []agent.Middleware
    Files              FilesConfig       // Backend、Tools、Dialect、Permissions、BinaryOffload
    SubAgents          SubAgentsConfig   // Agents、Async、Remote、GeneralPurpose(*bool)、Runner、MaxRunning、Wake
    Skills             SkillsConfig      // Dirs、Tools、Resolver、Backend/Catalog/GateOffered
    Memory             MemoryConfig      // AGENTS.md 文件、长期记忆 kv
    Approval           ApprovalConfig    // InterruptOn、Configs
    Context            ContextConfig     // Summarization、PromptCaching
    Persistence        PersistenceConfig // Store、Durability、Multitask、ModelLog、SessionLog（见下方说明）
    MCP                []mcp.ServerConfig
    Extensions         *ext.Host
    Profiles           *Profiles
    Interpreter        Interpreter
    WithoutMiddleware  []string
    AgentOptions       []AgentOption // 底层 agent.Config escape hatch（含泛型 Output）
    Debug              io.Writer
}
func NewConfig(cfg Config) (*Agent, error)
func OpenConfig(spec string, cfg Config) (*Agent, error)
```

现有 `With*` option 一一映射到上述字段。M4 时 `Middleware` 曾暂为 `agentkit.Middleware`；M6b 删除门面时按原计划一次性迁到 `agent.Middleware`。Go 没有函数重载：若直接把 `New`/`Open` 改成 Config 签名，`deep.New(model, opts...)` 和 `deep.Open(spec, opts...)` 会立即失去源码兼容，违背本里程碑的兼容目标；因此迁移期构造函数使用 `NewConfig`/`OpenConfig`（另有 `OpenWithConfig`），破坏性改名留给 M6。M4 时 deep 仍通过 agentkit 兼容层运行，`ModelLog`/`SessionLog` 只是旁路观测配置；M6b 切到 `agent` 核心后两者删除，合并为同线程 `RequestLog`。

## 8. 可选的 `flow`

`flow.StateGraph[S]` 保留现在的类型化状态图写法（`AddNode`、`AddEdge`、`AddConditionalEdges`、`AddSend`、reducer tag），`Compile` 产出一个 durable 函数：每个 superstep 的每个任务是一个 `Step`，fan-out 是 `Go`，`Interrupt` 是 `Await`。`kernel/inspect` 改成基于日志的通用调试器（阶段 2 的 `dev`）。

M5 实施时固定如下：发送边沿用现有 kernel API 命名为 `AddSendEdges`（设计文中的 `AddSend` 是概念名）。`Compile` 返回 `Runnable[S]`，一个 durable 线程对应一次 workflow 实例；规范化 input 写入根步骤 `input#1`，后续继续同一线程传 `nil`。重复传相同 input 是幂等重放，传不同 input 返回 `ErrInputConflict`，不会像 kernel 的 `Values` 那样丢弃待办任务重新开始。节点 partial-state 写法和 `Command{Update, Goto, Send}` 保留；fan-out 的 overlay 只在对应 Send 任务内替换 channel，不写回共享 state。superstep 内所有任务先并发执行，再按任务顺序一次性应用 reducer；未被 reducer 管理的 channel 在同一 superstep 被写两次返回 `ErrInvalidUpdate`。`flow.InterruptAs[T]`/`flow.Resume` 要求显式 key；节点内可用 `flow.DurableContext` 取得 `durable.Ctx` 执行嵌套 `Effect`。节点重试用 `WithRetry`；因为执行层是 durable，最终节点错误会作为该 durable Step 的 outcome 记录，而不是像 kernel checkpoint 那样在下一次普通 continue 中自动重跑。

M5 的 `flow` 只覆盖设计句明确要求的类型化状态图核心：静态/条件/Send 路由、reducer、并发/递归限制、节点 retry、显式 keyed interrupt、崩溃恢复。kernel 的 subgraph、cache policy、defer 节点、静态 interrupt_before/after、checkpoint history/time travel/update-state、事件流不在 M5 范围内；M6 删除 kernel 前如仍有需要，必须另立设计补齐，不能通过重新依赖 kernel 实现。

迁移采用“最新状态播种”而不是逐条复制 kernel checkpoint 历史：迁移器解析 checkpoint delta 链，把最新 channel values 作为已播种的 `input#1` outcome 写入 flow 线程。空 pending 表示源线程已完成，flow 直接返回迁移状态而不重新执行 START；有 pending checkpoint task 时默认跳过该线程，只有显式 `-in-flight` 才把 pending node/overlay 播种进去；带 deferred task、kernel subgraph 线程 ID 或 record-only 静态 interrupt 暂停的线程即使指定 `-in-flight` 也跳过，因为 M5 `flow` 没有 defer/subgraph/static interrupt 语义。因为 kernel 未提交 superstep 的部分已完成 task outcome 不能无损映射到 flow，`-in-flight` 明确接受这些未完成/部分完成节点可能再次执行；非幂等副作用线程应先人工完成或冻结后再迁。迁移是幂等的：目标线程已有完全相同 seed 时报告 already，有不同 seed/执行历史时报错。kernel thread id 不符合 log JSONL 的安全 id 时用 SHA-256 派生稳定 id，并在 header/seed 中记录源 id。M5 的命令行工具覆盖 v1 JSONL 日志和 SQLite checkpoint saver；加密 checkpoint 在命令行缺少密钥输入时显式跳过，调用方可用带密钥的 `checkpoint.Encrypted` saver 走库内迁移。storesaver/PostgreSQL/MySQL 的 checkpoint 表不是统一单机文件格式，命令行迁移在后续工具里程碑补齐，库内迁移实现仍按 `checkpoint.Saver` 接口分层。

## 9. 包级映射

| 旧包 | 新位置 | 处理 |
|---|---|---|
| `session` | `log` | 改名、扩展执行条目类型 |
| `kernel` | `durable` + `flow` | Pregel 循环删除，状态图 API 迁到 `flow` |
| `kernel/checkpoint`、`store/kernelsql`、`kernel/checkpoint/sqlite` | — | 删除 |
| `kv` | `kv` | 改名 |
| `agentkit` | `agent` | 重写循环；`prebuilt` 按阶段 4 拆到 `x/mw` |
| `agentkit/agenttest`、`mwtest`、`trajectory` | `agent/mwtest`；其余暂无替代 | `mwtest` 保留，agenttest/trajectory 待阶段 2/4 重新设计 |
| `deep` | `deep` | 改为 Config 预设 |
| `graph/`、`graph/kernelgraph` | — | 删除；声明式状态图由 `flow` 承载，runtime 侧旧 DSL 不迁移 |
| `store` | `log`/`kv` 的 SQL 实现 + runtime | kernel checkpoint 部分删除；KV/lease 表面改名保留，runtime 业务表拆分延后 |

## 10. 迁移计划

| 步骤 | 内容 | 兼容措施 |
|---|---|---|
| M1 | `log` 落地（session 改名 + 执行条目类型），`logtest` 契约 | `session` 保留为类型别名 |
| M2 | `durable` 实现 + `durabletest`（每次 Append 处注入崩溃、确定性检查） | 无 |
| M3a | `agent` 持久循环 + 中间件 + 状态 / steering / 结构化输出 / 事件流核心 | 新增 API；`agentkit` 暂不变 |
| M3b | `agentkit` 变成转调 `agent` 的门面，移植完整语义回归 | agentkit 的 hook 通过适配器继续可用；节点 hook、channel、jump、嵌套 interrupt、steering、outcome-unknown 对账和流式事件都必须保持语义 parity，不做能力检测降级 |
| M4 | `deep` Config 化（迁移期为 `NewConfig`/`OpenConfig`）；`With*` 兼容包装 | 旧调用方式编译通过 |
| M5 | `flow` + 数据迁移工具 `threads3 migrate`：session v1 日志 → log v2；kernel checkpoint 线程 → flow 线程（只迁最新状态） | 迁移工具幂等、可重复执行（M6c 随 checkpoint API 删除该工具；未迁移的 checkpoint 不再可在线升级） |
| M6a | `agent` 的 deep 迁移原语（`ToolOutcome` 原子工具状态、`PromptContext` 分支投影）；`kernel/kvstore` 迁为 `kv` | 无旧执行包删除；破坏性 API 写入迁移文档 |
| M6b | `deep` 真正改写到 `agent` 核心与洋葱中间件，移植完整语义回归 | 工具恰好一次、审批、子 agent、文件系统、异步任务、解释器、上下文管理不降语义 |
| M6c | 删除 `kernel`、`checkpoint`、`agentkit` 门面与旧 `graph`；更新 `api/*.txt`、`docs/migration.md` | 发布 0.5.0（破坏性） |

M3 拆分是实施时修正：`agent` 核心循环本身已经改变线程模型（持久执行 + 输入 Await），需要先单独审查；`agentkit` API 面和语义回归很大， façade 迁移放在 M3b，避免一个不可审查的大 PR。

M6 拆分是实施时修正：M3b 的 agentkit 兼容层保留了 kernel `State`/channel/write/interrupt 作为过渡数据语义，deep 仍大量直接依赖这些类型；把 deep 真正迁到 `agent` 核心不是机械删除。为避免一个不可审查的大 PR，先落地 deep 迁移所需的 `agent` 原语和 `kv` 独立包（M6a），再做 deep 全量语义重写（M6b），最后删除旧执行包（M6c）。

M6b 实施时固定四个原语层面的取舍：

1. 输入变换必须有持久语义。二进制媒体 offload 不能只改单次模型请求，因此 `agent.InputProcessor` 在 memoized input step 内运行；实现必须确定性，外部写入必须幂等（内容寻址 blob 满足这一点），变换后的消息随 input step 原子进入日志。
2. deep 的总结不再是“只折当前请求”的易失逻辑，而是写入 `log.Compaction`、与 assistant 回复原子提交；`Result.Messages` 因此是压缩后的模型可见投影，完整历史仍在不可变日志里。这纠正了崩溃后压缩上下文丢失的问题，属于有意语义升级。
3. 解释器桥接工具通过 `agent.CallTool` 重新进入同一条洋葱 tool middleware 链。嵌套调用是调用方 durable scope 下的子操作，审批暂停重放时不重复执行已完成调用；调用顺序由解释器按脚本调用序号串行化，保证 ordinal key 可重放。`eval` 本身是可重放计算，真正的外部写入由被桥接工具各自的 `Effect` 保护，所以 eval 不再因为桥接了写工具而整体变成非幂等 effect。
4. durable `Effect` 的函数体和 `Step` 一样使用自身 key 作为嵌套 scope。否则 effect 内的嵌套操作会消耗父 scope 的序号并与后续根操作冲突。日志线程 id 允许层次路径段（如 `<thread>/task/<call>`），JSONL 用可逆编码映射目录名；每段仍只允许 ASCII 字母数字、`_`、`-`。

M3b 实施时进一步明确：这里说的“facade”不是只在简单配置下转调、复杂配置回退旧引擎，而是完整兼容层。兼容层可以把旧 kernel 的 `State`/channel/write/interrupt 类型当作过渡期的数据语义继续使用，但调度执行必须改由 durable 的 `Step`/`Await`/`Effect`/`Go` 承载：每次 hook 尝试是 memoized step，interrupt 是 keyed await，副作用仍按 outcome-unknown 对账。实施时再固定三点：一个 superstep 内各 task 先分别记忆化控制 outcome，所有 task 就绪后用一个 `commit` StepEntries 按 task 顺序原子写入 message 条目；在审批/暂停中收到新 input 时，facade 用保留的 preemption 答复结束当前未决等待并丢弃该 superstep 的全部 outcome 写入；`kernel.Journal` 通过 `TaskEnv.JournalRun` 映射为嵌套 durable step，崩溃恢复不重跑已记录子步骤。这样 M6 删除旧 Pregel/session-loop 引擎时不会丢掉节点 hook、jump、嵌套审批或 steering 语义。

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
| 4 | `agent` 循环 + 中间件（M3a）；移植 agentkit 语义测试和门面（M3b） |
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
