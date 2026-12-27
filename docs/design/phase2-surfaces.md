# 阶段 2：应用形态（`serve`）、开发者工作台（`dev`）、参考应用（`threads3 code`）

状态：设计稿。依赖阶段 1 的 `log` / `durable` / `agent` 和 `ext`。工期估计 4–6 周。

## 1. 背景

能力是否好用，最终由"怎么跑起来、怎么调试、有没有真实应用在用"决定。对标框架在这三点上都很完整：

| 框架 | 应用形态 | 调试 | 参考应用 |
|---|---|---|---|
| DeepSeek Harness | web / headless / sdk / sdk-minimal / acp 五种 profile | web 应用 + 插件管理 | dsh 本身（桌面、CLI、Web） |
| Pi | 交互 TUI、RPC 模式、SDK | 会话树浏览、`/tree`、fork | pi coding agent |
| LangGraph | Agent Server、SDK | LangGraph Studio | deepagents-cli |
| Eino | 自建服务 | Eino DevOps（IDE 插件，可视化图调试） | — |

threads3 现状：服务端、A2A、ACP、AG-UI 都在私有 runtime 仓库；v0.4 kernel 自带的 inspect 调试器已随旧执行 API 删除；没有自家参考应用。

## 2. 目标

1. `x/serve`：一套服务端内核 + 多种协议适配，开源。
2. `x/dev`：本地开发工作台（Web UI + CLI），基于日志，对 agent 和工作流都适用。
3. `x/code`：用框架自己做一个编码 agent，作为参考应用和 dogfooding 场景。
4. 三者都通过 `ext` profile 组装，和 DeepSeek Harness 的 profile 思路一致。

## 3. `x/serve`：服务端

### 3.1 分层

```
协议适配层   http(rest+sse) · jsonrpc(stdio/ws) · acp · a2a · ag-ui · openai-responses
    │
服务内核     Registry（agent 目录） · Runner（队列+租约+调度） · Auth · Quota · Hooks
    │
阶段 1 核心  agent / durable / log / kv
```

### 3.2 服务内核

```go
type Server struct { /* ... */ }

type Config struct {
    Agents     Registry          // name → AgentFactory（按需构建、按 ext.Host.Version 重建）
    Store      log.Store         // 线程日志
    KV         kv.Store
    Queue      Queue             // 内存 / SQL（FOR UPDATE SKIP LOCKED）/ Redis
    Auth       Authenticator     // Bearer / OIDC / mTLS；产出 Principal{Tenant, User, Scopes}
    Quota      QuotaPolicy       // 每租户并发、速率、token 预算
    Triggers   []Trigger         // cron / webhook / 队列消息
    Extensions *ext.Host
}

func New(cfg Config) (*Server, error)
func (s *Server) Handler() http.Handler
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error
```

核心对象：

| 对象 | 说明 |
|---|---|
| Thread | 一份日志；`tenant/user/thread` 三级命名空间 |
| Run | 线程上一次调用（输入 → 结束 / 暂停 / 失败）；状态从日志投影得出，不再另建表 |
| Task | 队列里的一项工作：新输入、恢复、对账答复、定时触发 |
| Approval | `durable.Await` 产生的待办，按 Principal 和规则路由给审批人 |

Runner：

- worker 从队列取 Task，用 `durable.Run` 在线程上执行；线程写租约保证同一线程同一时刻只有一个 worker。
- worker 崩溃：租约过期后其他 worker 接手，从日志重放，恰好一次语义由阶段 1 保证。
- 后台运行：`POST /threads/{id}/runs?background=true` 立即返回 run id，客户端用 SSE 订阅或轮询。审批恢复也可用 `POST /threads/{id}/resume?background=true` 进入同一队列；空 answers 表示在答案已持久化后只做 continuation 恢复。outcome-unknown 对账也可用 `POST /threads/{id}/reconcile?background=true` 排队执行 verdict 写入和后续 workflow。
- 取消：写 `cancel` 条目 + context 取消；进行中的 `Effect` 不强杀，结束后再停。

### 3.3 REST + SSE（主协议）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/v1/agents` | agent 目录（含能力、版本、可用性） |
| POST | `/v1/threads` | 新建线程 |
| GET | `/v1/threads/{id}` | 线程信息、当前状态、待办审批，支持时附带已提交的答复键 |
| POST | `/v1/threads/{id}/runs` | 发送输入；`stream=true` 返回 SSE |
| GET | `/v1/threads/{id}/runs` | 列出该线程当前保留的 operational run 摘要，用于发现可轮询/取消的 run id |
| POST | `/v1/threads/{id}/resume` | 回答 Await（审批、补充输入）；`background=true` 时排队执行，`stream` 与 `background` 互斥 |
| POST | `/v1/threads/{id}/reconcile` | 对账答复（applied / rerun）；`background=true` 时排队执行并返回 run id；可选 `verdict.write_id` 去重客户端重试 |
| POST | `/v1/threads/{id}/steer` | 运行中插入消息 |
| POST | `/v1/threads/{id}/fork` | 从某条目 fork |
| GET | `/v1/threads/{id}/entries` | 日志分页（调试、审计） |
| GET | `/v1/threads/{id}/entries/stream` | immutable 日志条目 SSE；跟随同一 store 上任意 worker 的后续追加 |
| DELETE | `/v1/threads/{id}/runs/{run}` | 取消 |

当普通待答事项仍在日志中，支持 `serve.ResumeListingQueue` 的队列会让 `GET /v1/threads/{id}` 额外返回 `submitted_answers`。它只列出该分支当前待答且已经提交到队列的顶层键。`SQLQueue` 包括仍在租约内的任务。客户端可暂时收起相应的操作按钮，保留未提交的其他待办。队列中的答复被取消后，若日志仍在等待，应重新显示相应操作。

空数组表示本次查询没有匹配项。字段缺失时可能没有普通待答事项或该队列不支持查询。读取失败时会返回 `submitted_answers_unavailable: true`，此时应重新核对，避免盲目提交。队列记录只说明答复已接收，最终执行情况以运行记录和日志为准。该查询无锁，不能用于并发去重，也不涉及 `outcome_unknown` 的对账。

调用级 SSE 事件就是阶段 1 的 `agent.Event` 的 JSON 形式；`Last-Event-ID` 对应持久 message 的日志 `Seq`，断线重连从该位置续传。`entries/stream` 则直接流式传输 immutable log entry，事件 id 是连续 entry `Seq`，`Last-Event-ID` 表示客户端已收到的最后一条，重连从下一条开始。

### 3.4 其他协议

| 协议 | 用途 | 映射 |
|---|---|---|
| JSON-RPC（stdio / WebSocket） | SDK 和嵌入式宿主（阶段 5 的 Python/TS SDK 基于它） | 方法与 REST 一一对应，事件用 notification 推送 |
| ACP | 接入编辑器（Zed 等） | session ↔ thread，tool call 权限请求 ↔ Approval |
| A2A | agent 之间互调 | Task ↔ Run，artifact ↔ 结构化输出 |
| AG-UI | 前端流式协议 | 文本/工具/状态增量事件直接翻译 |
| OpenAI Responses | 兼容现有客户端 | `previous_response_id` ↔ 服务端线程续接 |

每个协议是一个 `ext` 扩展（注册 HTTP 路由或 stdio 方法），profile 里按需启用。

### 3.5 Profile

```yaml
# profiles/server.yaml
extensions:
  - {id: rest,   use: serve/rest,  config: {addr: ":8080"}}
  - {id: a2a,    use: serve/a2a}
  - {id: auth,   use: serve/oidc,  config: {issuer: "https://idp.example.com"}}
  - {id: queue,  use: serve/sqlqueue}
  - {id: otel,   use: tracing/otel}
```

预置 profile：`server`（REST + 队列 + 认证）、`headless`（一次性运行，无服务）、`sdk`（JSON-RPC over stdio）、`acp`、`minimal`（只有 REST，无认证，开发用）。

## 4. `x/dev`：开发者工作台

### 4.1 功能

| 视图 | 内容 |
|---|---|
| 线程列表 | 按 agent、状态（运行 / 暂停 / 失败）、时间筛选 |
| 会话树 | 日志条目的树形展示；点任一条目可 fork、从此重放、对比两个分支 |
| 时间线 | 每个 Step 的开始/结束、耗时、重试、缓存命中；并行步骤画成泳道 |
| 上下文检视器 | 某次模型调用的完整请求：system 各段、每条消息、tool schema、skill 描述；每段 token 数、占比、缓存命中（Anthropic breakpoint / 前缀缓存） |
| Model I/O | 请求和响应原文（脱敏后的 provider HTTP） |
| 审批面板 | 待办 Await：批准 / 编辑 / 拒绝 / 自定义答复 |
| 成本 | 按线程、按模型、按工具汇总 token 和费用（价格来自阶段 3 的模型目录） |
| 扩展 | 已加载扩展、事件目录、订阅关系、`Dump` 出的 profile |
| 工作流图 | `flow` 状态图的拓扑，当前运行位置高亮 |

### 4.2 实现

- 后端：`x/serve` 的 REST API 加 `/v1/dev/*` 调试端点（只读默认，`--allow-write` 才允许 fork / resume）。
- 前端：嵌入式静态资源（沿用 v0.4 `kernel/inspect` 的做法：无外部资源、严格 CSP、只用 `textContent` 渲染），用 Preact + 原生 SSE，构建产物 `go:embed`，体积目标 < 300 KB。
- CLI：`threads3 dev [--store DIR] [--profile dev.yaml]` 启动；`threads3 logs <thread>`、`threads3 tree <thread>`、`threads3 fork <thread> <entry>` 等命令走同一套 API。
- 热重启：`threads3 dev --watch` 监听源码变化，重新编译并重启进程；线程因为是持久的，重启后从日志接着跑，正在暂停的审批不丢。

### 4.3 安全

只监听 `127.0.0.1`；写操作需要启动时显式开启；Model I/O 视图默认脱敏 API key、Authorization 头和 `ext` 里标记为 secret 的字段。

## 5. `x/code`：参考编码 agent

### 5.1 定位

一个可以日常使用的终端编码 agent，功能对标 Pi coding agent 和 deepagents-cli，同时是框架的验收场景：任何核心 API 不好用，在这里最先暴露。

### 5.2 功能

| 功能 | 实现 |
|---|---|
| TUI | Bubble Tea（`charmbracelet/bubbletea`）+ Lip Gloss；流式渲染、diff 预览、折叠工具输出 |
| 工具 | read/write/edit/glob/grep/bash（沙箱：bwrap / Seatbelt）、git、web_fetch、web_search、todo |
| 上下文 | 自动发现 `AGENTS.md`/`CLAUDE.md`、skills、项目 profile；`@file` 引用；粘贴图片 |
| 会话 | JSONL 日志（`~/.threads3/sessions/<project>/`）；`--continue`、`--resume` 选择器、`/tree` 浏览、`/fork` |
| 队列 | steer（当前步骤后插入）和 follow-up（本轮结束后执行）两种排队消息，中止时退回编辑器 |
| 斜杠命令 | `/model`、`/compact`、`/cost`、`/approve-mode`、`/undo`（git worktree checkpoint）、扩展注册的命令 |
| 审批模式 | plan（只读）、ask（写操作逐个确认）、auto（只对危险命令确认）、yolo |
| 扩展 | 项目 `.threads3/profile.yaml` + 用户 `<configdir>/profile.yaml` 分层；项目级扩展需要先信任项目（`internal/trustpin`） |
| 无头模式 | `threads3 code -p "..." --output json`，供 CI 使用 |

### 5.3 组装方式

`x/code` 本身就是一个 profile：

```yaml
extensions:
  - {id: tui,      use: code/tui}
  - {id: coding,   use: code/tools,    config: {sandbox: workspace-write}}
  - {id: context,  use: code/context}   # AGENTS.md、skills 发现
  - {id: commands, use: code/commands}
  - {id: approve,  use: code/approval,  config: {mode: ask}}
  - {id: git,      use: code/git-checkpoint}
```

用户可以替换任意一行，例如换成自己的审批扩展。

## 6. 测试策略

- `x/serve`：协议契约测试（每个协议一套黄金用例：同一脚本化 fake model 跑出的事件序列必须一致）；worker 崩溃注入（杀 worker → 另一 worker 接手 → 副作用恰好一次）；多租户隔离测试（跨租户读写一律 404）。
- `x/dev`：前端用 Playwright 跑关键路径（打开线程、fork、审批）；后端 API 用 httptest。
- `x/code`：TUI 先用 Bubble Tea v2 model 级测试与 fake model 端到端流式/审批测试（上游暂无稳定的 v2 `teatest`）；后续覆盖"改 bug → 跑测试 → 提交"全流程；无头模式进 CI。

## 7. 里程碑

| 周 | 交付 |
|---|---|
| 1（P2M1） | 服务内核（Registry、Runner、内存队列）+ REST/SSE |
| 2a（P2M2a） | SQL 队列与 Runner 崩溃恢复 |
| 2b（P2M2b） | 认证、配额、触发器；JSON-RPC |
| 3a（P2M3a） | OpenAI Responses、AG-UI 适配 |
| 3b（P2M3b） | A2A 适配 |
| 3c（P2M3c） | ACP 适配；预置 profile |
| 4a（P2M4a） | `dev` 调试端点 + CLI（线程、会话树、时间线、上下文、Model I/O、用量） |
| 4b（P2M4b） | `dev` 嵌入式前端（线程、会话树、时间线、上下文检视器） |
| 4c（P2M4c） | `dev --watch` 热重启、高级视图（审批、扩展、工作流图、分支对比） |
| 5a（P2M5a） | `code` 编码基础：文件/Shell/Git/Web/Todo 工具、上下文发现、会话、审批模式 |
| 5b（P2M5b） | `code` TUI、steer/follow-up 队列、斜杠命令、git checkpoint/undo |
| 6 | `code` 扩展与信任、无头模式；三者联调与文档 |



P2M1（第 1 周，REST/SSE 原型）实施时固定以下边界：

- 同步 `stream=true` 请求在 HTTP 连接所在的调用方上下文执行（断开连接即取消），只有后台 / 非流式运行进入 Runner 队列。
- SSE 的 `id` 只对持久 `message` 事件使用日志 `Seq`，瞬时 delta/result 事件没有游标 id，`Last-Event-ID` 重连重放的是持久消息而不是瞬时 token。
- 线程 id 是层级路径；REST 客户端必须把整个 id 作为单个 URL path segment 转义（例如 `tenant%2Fuser%2Fthread`）。
- `GET /v1/threads/{id}` 的 ready/paused/outcome-unknown 由分支上的 `Await`/`Resume`/`Effect`/`Reconcile` 纯投影得出；内部 `agent/input/` 等待视为 ready。执行到 Step 中间且没有 Runner 活跃记录时无法只靠日志区分“崩溃”与“仍在跑”，状态报告为 `unknown`；子线程内部待办的递归汇总留给后续 Runner 投影。
- P2M1 的内存队列与 run 状态是易失操作状态，并受 `Config.MaxRuns` 上限约束；它们不是权威业务表。SQL 队列、跨进程租约恢复和完整日志投影在第 2 周实现。
- P2M1 的取消先取消排队项或运行 context；进行中的 `Effect` 仍按阶段 1 语义在边界停止。是否额外写显式 `cancel` 会话条目推迟到取消语义进入核心日志词汇时再定，避免服务层私造执行记录。
- Registry 目录携带调用方登记的描述、版本和能力声明；不会因为列目录而主动构建 factory 来探测可用性（构建 agent 可能打开外部资源）。真实健康/可用性探测留给后续 profile 生命周期管理。
- 显式 `at` fork 目标必须位于当前分支的 durable 执行边界（`Step`/`Await`/`Effect`/`Reconcile`）；否则可能切开原子提交批次并重放已提交回复。按会话条目任意 fork 的友好映射需要核心层记录批次/安全边界，留到后续里程碑。

P2M2a（第 2 周前半，SQL 队列）实施时固定以下边界：

- 第 2 周按语义边界拆成两个可独立合并的里程碑：P2M2a 先做队列租约与崩溃恢复；认证、配额、触发器和 JSON-RPC 归 P2M2b。
- `Queue` 从一次性 dequeue 改为租约接口：`Dequeue` 返回 `Lease`，worker 用 `Renew` 续租，只在到达终态后 `Done` 确认。未确认而崩溃的任务在租约过期后重新可见；因此队列投递是 at-least-once，副作用恰好一次仍由 `agent`/`durable` 的日志重放保证。
- `SQLQueue` 是 `database/sql` 实现，复用 SQLite/PostgreSQL/MySQL 方言；表 `serve_queue` 记录输入、owner、租约截止时间和尝试次数；租约比较使用数据库服务器时钟，避免 worker 时钟偏差造成提前接管。PostgreSQL/MySQL 使用 `FOR UPDATE SKIP LOCKED`，SQLite 用条件更新竞争租约。输入以 `agent.Input` 的 JSON 形式保存；出队按数据库入队时间排序，但不是跨并发写入的严格 FIFO 保证。Runner 给每次输入设置 `agent.Input.Key = run id`，agent 在输入步骤里原子写入去重收据；崩溃恢复时相同 key 不会被当成下一轮用户输入；若后续输入已经完成，重试仍返回该 key 对应轮次的答案。
- 普通续租失败不会强杀已经启动的执行：执行中的非幂等副作用不能安全中止；线程写租约和 memoization 会阻止重复副作用。确定性的租约丢失（行被删除或 owner 已换）会取消 worker context，在执行边界停止，避免跨进程取消后仍继续运行。过期租约可能造成额外重放工作，但不会改变语义结果。
- 应用层失败（agent 构造失败、模型失败、逻辑失败）视为该次运行的终态并确认出队，不自动无限重试；SQL 队列保证的是 worker/进程崩溃后的恢复，不是业务错误重试策略。退避、最大尝试次数和死信队列留到后续触发器/调度设计。
- SQL 队列实现 `CancelingQueue.CancelTask`，通过删除 queue task 持久化取消；即使 worker 在取消后崩溃，任务也不会恢复重跑。因用户取消或服务关闭而产生的 `context.Canceled` 不作为终态确认出队：取消成功时行已删除，取消未持久化或 worker 只是 shutdown 时租约过期后会重新投递。内存 run 索引仍用于活跃执行和取消；SQL 队列另用 `serve_runs` 表共享 queued/running/terminal 状态，任一服务进程都能轮询已由其他 worker 完成的 run；普通 `Done` 也记录终态，且取消不会覆盖已提交的完成结果。该表是操作状态并会清理过期终态，不是业务审计日志。

P2M2b（第 2 周后半，访问控制 / 配额 / 触发器 / JSON-RPC）实施时固定以下边界：

- 认证只定义 `Authenticator`/`Principal` 与静态 Bearer 实现；OIDC、mTLS 和组织级审批路由通过同一接口由宿主或后续 profile 扩展接入。启用认证后，服务端自动生成的线程 id 使用调用方 `tenant/user/thread` 命名空间，越权读写按 404 隐藏；`tenant:admin` 是本租户管理范围，不是跨租户超级用户。
- 配额优先在入队前准入，避免单进程部署中的超配请求先占用队列；SQL/共享运行队列的执行权可能转移到其他进程，因此只在执行 worker 上准入，避免无法序列化的租约被重复计费。`MemoryQuota` 是单进程实现；多进程部署必须注入共享 `QuotaPolicy`。token 预算依赖 `agent.Result.Usage` 汇总本次调用实际执行的模型 usage，持久重放不重复计费；嵌套 agent 和供应商未报告的 usage 仍是尽力而为信号，不是精确计费系统。
- 内置触发器是基础原语：标准五字段 cron、固定间隔、以及 JSON webhook（模板仅支持 `{{body}}` 原文替换）。复杂 payload 映射、队列消息触发器和触发失败重试策略由宿主扩展或后续调度里程碑实现。
- JSON-RPC 覆盖当前 REST 的线程/运行方法；stdio 是可信本地宿主通道，因此绕过 HTTP 认证和命名空间检查，WebSocket 则在升级时执行同一个 `Authenticator`。`runs.stream` 用 `run.event` notification 推送事件；后台队列运行本身不建立事件订阅，跨连接事件订阅/背压缓冲留给 SDK 协议细化。
- WebSocket 使用 coder/websocket：标准库没有 WebSocket，coder/websocket 是无传递依赖、持续维护的窄依赖；引入版本固定为 v1.8.12。cron 解析使用 robfig/cron/v3 v3.0.1，避免手写cron 语义。


P2M3a（第 3 周前半，Responses / AG-UI）实施时固定以下边界：

- 第 3 周按协议边界拆分：P2M3a 先做 OpenAI Responses 与 AG-UI，A2A、ACP 和预置 profile 分别归 P2M3b/P2M3c。适配器当前作为 `x/serve` 的 HTTP 路由挂载；把协议适配包装成可逆 `ext` 扩展并由 profile 启用，与 ACP 一起在 P2M3c 完成。
- `POST /v1/responses` 是 OpenAI Responses 的兼容子集，不是完整 OpenAI API：`model` 是服务端注册的 agent 名；`input` 支持字符串或文本 message 数组；`previous_response_id` 继续同一服务端线程；`stream` 输出 Responses SSE。多模态内容、client tools、instructions、response format、后台模式、conversation 对象和 response 检索/删除端点暂未实现，未知字段按 400 显式拒绝而不是静默忽略。响应 id 是携带线程/运行引用的兼容令牌，不是独立可检索资源。
- Responses 非流式请求进入 Runner 队列并等待终态；流式请求与现有 `stream=true` REST 一致，在 HTTP 请求上下文直接执行。工具调用以 `function_call` 输出项表示；文本增量按语义事件输出。审批暂停和 outcome-unknown 映射为 `incomplete`，实际审批仍走 threads3 原生 REST/JSON-RPC，因为 Responses 没有等价语义。
- `POST /v1/agui/{agent}` 实现 AG-UI 1.0 的 HTTP+SSE 绑定：请求体是 `RunAgentInput`，响应每帧 data 为一个协议事件。服务端线程日志是权威历史；适配器把客户端 transcript 与服务端投影的最长一致前缀对齐，只提交新增尾部，冲突返回 409。`runId` 映射为 `agent.Input.Key`，传输重试不会重复执行同一逻辑输入；已经去重的重试只保证终态，不完整重建已丢失的瞬时 delta 流。client-provided tools、tool/activity/reasoning 输入消息、客户端 state 注入和 resume 输入暂不映射，收到后显式拒绝。
- 两种协议都复用同一 `Auth`/`Quota`/线程命名空间检查；协议适配层不得绕过 `agent`/`durable` 的 memoization、审批和副作用对账语义。


P2M3b（第 3 周中段，A2A）实施时固定以下边界：

- A2A 适配器仍以 `x/serve` HTTP 路由原型挂载：agent card 在 `GET /v1/a2a/{agent}/agent-card`，JSON-RPC 在 `POST /v1/a2a/{agent}/rpc`；标准 `.well-known` 发现路径和可逆 `ext` 包装留到 P2M3c。服务端只实现 A2A 1.0 的 PascalCase JSON-RPC 方法，因此 RPC 请求必须带 `A2A-Version: 1.0`；省略版本时按规范代表 0.3，本适配器显式返回版本错误而不是误当成 1.0。
- `contextId` 映射为服务端线程 id；缺省时服务端创建线程并返回该 id。一个 A2A Task 映射为一次 Runner invocation，而不是跨多次用户输入的逻辑任务：终态 Task 不接受继续输入，`taskId` 续接显式返回 UnsupportedOperation，下一零散用户轮次必须用 `contextId` 创建新 Task。`messageId` 映射为 `agent.Input.Key`，因此传输层重试同一逻辑消息不会重复执行。
- 当前只接受文本 parts；file/data parts 显式返回 ContentTypeNotSupported。最终 assistant 文本映射为 `response` artifact。审批暂停和 outcome-unknown 映射为 `TASK_STATE_INPUT_REQUIRED`，但恢复审批/对账仍必须走 threads3 原生 REST/JSON-RPC；A2A 输入不会绕过审批语义。
- `SendStreamingMessage` 用 SSE 返回初始 Task、状态迁移和最终 artifact 事件；当前从 Runner 操作状态轮询，不做 token/artifact 增量切片。`GetTask` 可通过 SQLQueue 的共享运行状态跨进程查找；`ListTasks` 当前基于本进程 Runner 顺序，仅适合原型部署，不支持真实分页游标。任务历史不能从共享运行状态准确重建前保持省略，`historyLength` 被接受但不会编造跨任务历史。
- `SubscribeToTask`、push notification 配置和 extended agent card 显式返回 UnsupportedOperation。认证按方法区分读/写 scope，线程命名空间过滤与 REST 相同；适配器不得把其他 tenant/user 的 task 暴露在 List/Get 中。


P2M3c（第 3 周后段，ACP / 预置 profile）实施时固定以下边界：

- `Server.ServeACP` 以 ACP v1 的 newline-delimited stdio JSON-RPC 服务单个已注册 agent；stdio 是可信本地宿主通道，不经 HTTP `Auth`/`Quota`。ACP session 映射为服务端 thread，`session/new` 创建 thread，`session/load` 恢复并先把持久文本历史重放为 `session/update`。
- prompt 的 `text` 原样进入会话；`resource_link` 基线映射为文本资源引用（不主动读取客户端文件或 URI），`resource`/image/audio 因未声明能力而显式拒绝。client-supplied MCP servers 不能安全地动态装进已经构建的服务端 agent，非空配置显式拒绝。
- 文本/thinking delta 映射为 message/thought chunks；tool start/result 映射为 `tool_call` 和 `tool_call_update`。`agent.RequireApproval` 暂停映射为 agent-to-client `session/request_permission`；只有 allow 选项按布尔 true 恢复，拒绝/取消按 false 恢复，恢复仍走 `agent.Resume`，不绕过 durable 审批日志。
- `session/cancel` 取消当前 prompt 调用并以 `cancelled` 结束该轮；文件系统、terminal、subagent、plan、模式、认证和 client-supplied MCP 生命周期不属于本原型。
- 预置 profile 先作为 `ext.Layer` 组合输入而非动态热加载：`PresetProfile` 返回 `server`、`headless`、`sdk`、`acp`、`minimal`，`ApplyProfile` 把行组合结果写入 `serve.Config.Surfaces`。HTTP 适配器仍在构建 Handler 时静态挂载/隐藏，ACP 由宿主显式调用 `ServeACP` 启动；真正运行期可逆 surface 注册需要后续 service-host 生命周期设计，不在本里程碑伪造。

P2M4a（第 4 周前半，调试 API / CLI）实施时固定以下边界：

- 第 4 周按可审查边界拆成三段：P2M4a 只交付后端调试 API 与 CLI；嵌入式前端归 P2M4b；`--watch` 热重启、审批面板、扩展/工作流拓扑和分支对比等高级视图归 P2M4c。
- 调试路由挂载在版本化的 `/v1/dev/*` 而不是设计初稿的 `/dev/*`，与 REST API 的版本策略一致。dev surface 永远显式 opt-in（`Config.Surfaces` 包含 `SurfaceDev`）；即使 `Surfaces == nil` 默认开放其他协议，也不会意外开放调试数据，现有预置 profile 也不启用它。
- 首批只读端点为 `threads`、`tree`、`timeline`、`context`、`model-io`、`usage`；`fork`/`resume` 复用原生写端点语义，但只有 `Config.DevWrite`（CLI `--allow-write`）开启时才可用。授权、租户命名空间和 scope 检查与原生 REST 一致，调试端点不绕过认证。
- tree 返回整份日志并标记 active branch；默认最多返回最近 5000 条。timeline 是从分支条目推导的操作视图：effect/await 可配成区间，step 目前只有完成条目时间，不能伪造开始时间或并行泳道。context token 数来自主仓内置粗略估算，不代表 provider tokenizer；缓存命中与精确费用依赖阶段 3 模型目录，当前 `usage` 只汇总 provider 汇报的 token，`cost` 保持不可用。
- Model I/O 读取 `Config.RequestLog` 写入线程的 `agent.model_exchange` 条目（模型请求/响应），不是 provider HTTP 抓包。脱敏是递归 key-based（如 `authorization`、`api_key`、`token`、`password`、`secret`），不能识别任意字符串中嵌入的密钥；`ext` 尚无统一 secret 字段标记，精确 secret 脱敏留到扩展 metadata 设计补齐。
- `threads3 dev` 当前是开源框架仓库里的本地原型 CLI，只监听 loopback，默认使用 `internal/configdir` 解析出的每用户配置目录下的 JSONL store。主模块按 layering 不能链接 SQLite，因此本里程碑不支持 `--store sqlite://...`；生产 SQL store 应由宿主服务直接暴露同一 `/v1/dev` API，CLI 通过 `--server`/`THREADS3_DEV_SERVER` 连接，并可用 `--token`/`THREADS3_DEV_TOKEN` 携带 Bearer token（拒绝向非 loopback 的明文 HTTP 发送 token）。`--profile` 也留到有 service-host 生命周期后的 P2M4c/后续里程碑，当前 CLI 直接构造 dev-only `serve.Config`。
- CLI 的 `logs`/`tree`/`fork` 都通过 HTTP API，不直接绕过服务端授权与写开关；没有注册 agent 的纯日志 dev server 仍可浏览历史，但不能执行新的运行。

P2M4b（嵌入式前端）实施时固定以下边界：

- 前端挂载在同一 surface 的 `/v1/dev/`（API 仍位于其下的 `/v1/dev/threads...`），Go embed 静态文件；严格 CSP、无外部资源，动态数据全部经 DOM 文本渲染。静态 shell 本身不含线程数据，因此不重复要求 Authorization；所有 API 请求仍由浏览器端输入的 Bearer token 按 read scope 授权。
- UI 使用 Preact（`x/serve/devui-src` JSX 源码，esbuild 产物提交在 `x/serve/devui`），Go 用户构建/运行不需要 Node；当前产物约 22 KB，低于 300 KB 预算。本里程碑覆盖线程列表、会话树、时间线、上下文检视器、Model I/O 与用量视图；fork/resume 交互、审批面板、扩展/工作流拓扑、分支对比和自动刷新仍归 P2M4c。

P2M4c（watch 与高级视图）实施时固定以下边界：

- `--watch` 是面向框架源码开发的原型：必须在 threads3 Go module 内启动；它按需用 npm 重建嵌入式前端，再执行 `go build ./cmd/threads3`，每一代写入独立临时二进制（避免覆盖仍在运行的 Windows 可执行文件），随后杀掉旧进程并启动新进程。监听每 500 ms 扫描 `.go`/`.jsx`/`.css`/`.html`/`package.json` 的 size+mtime 指纹，跳过 `.git` 和 `node_modules`；不引入平台特定 fsnotify 依赖。重启会中断当前 HTTP 连接和进程内 runner，但线程日志与审批状态是持久事实。
- tree 视图现在在 durable 边界条目上提供 fork 表单，仍受 `Config.DevWrite` 与写 scope 约束。审批面板列出分支投影出的待办 `Await` 并支持批准/拒绝/自定义 JSON 答复；`outcome_unknown` 的非幂等副作用不能靠布尔审批解决，因此只提示用原生 reconcile API，不伪造批准按钮。
- 分支对比接受同一 active branch 上两个 durable 边界条目，重建各自父链后求公共前缀和分叉后缀；输出默认每侧 200 条、上限 1000 条并带总数/truncated 标记。它不是任意日志拓扑的图形 diff。
- 扩展端点读取注册时显式提供的 `serve.AgentDiagnostics.Extensions` 快照：已加载扩展、事件目录、订阅关系，以及 `ext.Boot` 记录的 profile rows；`serve.DiagnosticsFor` 可从已经构建好的 deep agent 提取 `deep.Agent.DevExtensions()`，但 dev endpoint 不会为了调试而调用 factory 构建 agent（构建可能打开外部资源）。没有注册诊断的 agent 明确返回 `registry_available:false`，只显示线程中观察到的条目类型统计。快照内容仍走与 Model I/O 相同的递归 key-based 脱敏，不能证明任意字符串无密钥。
- 工作流图是从 `Step`/`Effect`/`Await`/`Child` 执行事实推导的操作链并标为 `inferred:true`；`x/serve.Agent` 会话接口本身不携带 `flow.StateGraph` 拓扑，因此本里程碑不伪造精确 flow 图。宿主未来可通过调试 metadata provider 暴露真实拓扑。
- UI 的高级视图仍是同源静态调试工具；自动刷新默认关闭，开启后每 3 秒重拉线程列表和当前 projection。

P2M5a（第 5a 周，编码基础）实施时固定以下边界：

- 本里程碑交付的是可嵌入的 `x/code` 组装层，不包含 Bubble Tea TUI；因 TUI 依赖尚未引入，主模块中的 `x/code` 暂不拆独立 Go module。P2M5b 引入 TUI 时再按“重型依赖独立 module”的原则重评。
- 会话目录遵循仓库统一的 configdir 约定（`THREADS3_CONFIG_DIR` → XDG → `~/.config/threads3`）下的 `sessions/<project-key>/`，不是字面 `~/.threads3/sessions/`；这样与 web allowlist、测试隔离和 XDG 一致。`sessions` 与其项目目录必须由 threads3 创建/管理，不能用 symlink 重定位到其它存储位置；真实会话目录也不得落在工作区内，否则文件工具可能读到其它项目 transcript。
- 上下文发现覆盖用户/项目 `AGENTS.md`、`CLAUDE.md` 与 skills；文本 `@file` 已展开为显式不可信内容块。粘贴图片依赖 TUI 输入层，归 P2M5b；项目 profile 与信任机制仍归第 6 周。
- Git 支持先提供固定 argv 的沙箱化 `git_status`/`git_diff`/`git_log`；因为仓库配置可能触发辅助进程，这些只读语义的操作仍按 `exec` 参与审批。提交、stash checkpoint、`/undo` 与后台 shell 进程管理由 P2M5b 的交互层实现；P2M5a 明确不对外广告 `run_in_background`。
- 主 agent 与 sub-agent 共享同一 workdir 和审批策略，避免委派任务绕过工作区或审批边界。

## 8. 风险与待决问题

| 风险 / 问题 | 应对 |
|---|---|
| 协议多、维护面大 | 每个协议是独立扩展，核心只维护 REST/SSE 和 JSON-RPC |
| 前端技术栈引入 Node 构建 | 产物提交到仓库并 `go:embed`，Go 用户无需 Node |
| TUI 依赖较重 | 初稿倾向独立 module `x/code`；P2M5b 因根模块 `cmd/threads3` 直接嵌入 TUI，改为终端层直接依赖并固定版本，后续拆 SDK/CLI 时再重评 |
| 待决：队列默认实现选 SQL 还是 Redis | 倾向 SQL（复用日志存储，部署少一个组件），Redis 作为扩展 |
| 待决：`code` 是否内置 LSP | 倾向作为扩展提供（`code/lsp`），首版不做 |

P2M5b（TUI、队列、斜杠命令、checkpoint/undo）实施时固定以下边界：

- TUI 使用当前维护的 Bubble Tea v2 / Lip Gloss v2（`charm.land/...`）。这是对初稿“独立 module x/code”的显式调整：根模块 `cmd/threads3` 直接嵌入交互 shell，若在嵌套 module 中实现 TUI 会造成主 CLI 对未发布本地模块的 replace/version 耦合；因此本里程碑将终端依赖固定在主模块，但它们只被 `x/code/tui` 与 CLI 链接，不进入 durable/agent/deep 核心层。后续拆出独立 headless/SDK/CLI 边界时再重评 module 拆分。
- steer 通过 `Agent.Steer` 写入当前线程；follow-up 是 TUI 本地队列，在当前 invocation 到达终态后才作为下一次 durable input 提交。取消运行会把未提交的 follow-up 退回编辑器；已经进入 steer 或 durable input 的消息不撤回。
- `@image` 引用把工作区内 PNG/JPEG/GIF/WebP 作为图片块发送；终端剪贴板二进制图片协议差异较大，本里程碑先支持粘贴/输入图片文件引用，系统剪贴板图片留给后续平台适配。
- git checkpoint 不用 `git stash push`：它会真实改写工作区/index，且 untracked 恢复语义不适合自动撤销。实现用临时 index 记录整棵工作树（尊重 ignore）到 per-worktree 的 `refs/worktree/threads3/checkpoints/`；`/undo` 恢复该 tree，并删除 checkpoint 后新增的非 ignored 文件。为避免子目录 workspace 与仓库根路径混淆导致错误恢复，checkpoint 只在 workspace 就是 git worktree 根目录时启用；含 sparse/skip-worktree index 或 submodule 的仓库暂不支持并会明确拒绝，而不是恢复出错误的 index 状态；file↔directory 类型冲突且替换目录非空时也明确拒绝，避免误删 ignored 文件。checkpoint 契约只恢复文件内容、权限位与 index，不保留 inode/硬链接拓扑。
- `/compact` 先通过 compact_conversation 工具协议触发，而不是绕过模型直接改写投影；`/fork` 先支持当前叶子的整分支 fork，任意 entry fork 仍由 dev UI 的边界检查承担。

P2M6（扩展、信任与无头模式）实施时固定以下边界：

- profile 是启动期静态组合，不做热加载：项目层 `<project>/.threads3/profile.yaml` 先加载，用户层 `<configdir>/profile.yaml` 后加载并可按相同 id 覆盖；这与 `design-ext.md` 的 bundled → project → user 顺序一致，当前 `x/code` 尚无 bundled 层。嵌入 x/code 的应用可以在自己的进程里 `ext.Define` 额外 factory；CLI 内置 `code/prompt` 与 `code/command` 两个安全声明式 factory，不支持执行任意本地插件二进制。
- 项目 profile 采用 fail-closed 信任：只有当前文件内容的 sha256 已写入 `<configdir>/trusted-code-profile.json` 才加载；文件变化后立即重新拒绝。`threads3 trust [--workdir DIR]` 是显式人工信任操作，会 pin 当前精确内容。与 hooks/MCP 的“跳过并警告”不同，编码 agent 启动直接报错，因为 profile 可注入系统提示、命令和工具，静默降级会造成项目间行为不一致。
- 扩展工具不绕过编码 agent 的执行边界：`x/code` 在把 host 工具交给 `deep.WithExtensions` 前统一套用与内置 exec 工具相同的 sandbox wrapper；审批策略仍由 x/code 的最外层 policy 控制，扩展不能放宽它。
- 无头模式复用交互模式同一条 durable input 路径：`@file`/图片展开在提交 input 前完成。`threads3 code -p "..."` 默认输出最终文本；`--output json` 输出一行 JSON（`thread`、`status`、`text`、可选 `usage`、`pending`、`output`）。在 `ask` 模式下写操作会按设计暂停，JSON 的 `pending` 供 CI/宿主检查；需要自动执行时调用方显式选择 `--approve-mode auto` 或 `yolo`。`--continue` 可继续项目最近会话，`--resume` 是交互选择器，因此禁止与 `-p` 组合。
- 三者联调范围：TUI 的扩展 slash command 来自同一 profile host；headless 与 TUI 使用同一 agent 配置、会话存储、审批模式和 profile。扩展声明的 model/provider 不在本里程碑接入 CLI `--model`，因为 x/code 当前由调用方显式构造模型；该集成留到 phase 3 的模型配置统一设计。

