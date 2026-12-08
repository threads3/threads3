# 阶段 5：自我改进、安全加固、资产管理、多语言 SDK

状态：设计稿。依赖阶段 2（`serve` 的 JSON-RPC、`dev`）、阶段 3（模型目录、回调）、阶段 4（评测、记忆）。工期估计 4 周。

## 1. 自我改进闭环（对标 CrewAI train，并加上评测门禁）

### 1.1 流程

```
收集信号 ──▶ 归因 ──▶ 生成改进建议 ──▶ 评测验证 ──▶ 发布（灰度）──▶ 监控 / 回滚
```

| 环节 | 输入 | 输出 |
|---|---|---|
| 收集信号 | 日志里的用户反馈（👍/👎、文字）、审批被拒、工具错误、guardrail 失败、评测失败、成本或时延超标 | `signal` 条目（带来源线程和条目 ID） |
| 归因 | 一批信号 + 对应轨迹 | 问题聚类：哪个 prompt 段、哪个工具描述、哪个 skill、哪个中间件配置 |
| 生成建议 | 问题聚类 + 当前资产版本 | 候选修改：prompt 补丁、工具描述改写、新 skill / skill 修改、中间件参数调整 |
| 评测验证 | 候选修改 + 回归数据集（阶段 4）+ 新增的失败用例 | Comparison：提升了哪些、有没有退化 |
| 发布 | 通过门禁的候选 | 新资产版本（第 3 节），按比例灰度 |
| 监控 | 灰度期间的信号与指标 | 自动扩大或回滚 |

### 1.2 API 与命令

```go
type Optimizer interface {
    Propose(ctx context.Context, in ProposeInput) ([]Candidate, error)
}

type Candidate struct {
    Optimizer string            // 生成候选的 optimizer
    Asset     assets.Ref        // 要改的 kind/name；评测时再 pin 当前 base
    Patch     assets.Patch      // 结构化修改（不是自由文本）
    Reason    string            // 候选原因
    Signals   []string          // 引用的信号
    Base      assets.Ref        // 评测/发布守护的精确 base
}

func Improve(ctx context.Context, cfg ImproveConfig) (*Report, error)   // 一次完整闭环（durable 运行，可中断续跑）
```

- `threads3 improve --agent support --since 7d`：跑一次闭环，输出报告和候选 PR（资产存在 git 里时）。
- `threads3 train --agent support --iterations 5`：交互式训练，每轮人工给反馈（对标 CrewAI train），反馈作为高权重信号。
- 内置 Optimizer：`PromptRewriter`（基于失败轨迹改写 prompt 段）、`ToolDescriber`（模型频繁误用的工具改描述）、`SkillDistiller`（从多次成功轨迹提炼 skill）、`FewShotSelector`（从成功轨迹挑示例）。

### 1.3 约束

- 任何自动修改都必须过评测门禁；没有回归数据集的 agent 不允许自动发布，只能生成建议。
- 修改范围受白名单限制（默认只允许 prompt 段、工具描述、skill；中间件和权限配置只能人工改）。
- 每次发布记录完整来源：哪些信号 → 哪个候选 → 哪次评测 → 谁批准。

### 1.4 第 3 周实现边界

第 3 周落地为公共包 `improve` 与 CLI `threads3 improve/train`：

- 信号：宿主用 `improve.AppendSignal` 写入 `improve.signal` 日志条目；库会从日志推导工具错误和审批拒绝。显式 positive feedback 同时表示宿主批准把对应轨迹用作可复用训练材料；无模型 fallback 不会把普通失败原文复制进 prompt，但会复制宿主显式提供的 train feedback；模型增强 optimizer 的隐私边界由宿主选择的模型决定。成本/时延超标、guardrail 失败、离线评测失败这类宿主或外部流水线产生的事实，由宿主转成显式 signal（包内提供标准 kind），不在库内再做一套阈值策略。
- 归因：`improve.Attribute` 默认按 `<agent>/system` 与 `<agent>/tools/<tool>` 的资产命名约定归因；宿主可通过 signal 的 `asset` 或配置覆盖。
- Optimizer：实现 `PromptRewriter`、`ToolDescriber`、`SkillDistiller`、`FewShotSelector`。它们可选注入模型；无模型时产生确定性的结构化补丁，便于离线评测与重放。内置 optimizer 的资产配置只选择 kind/name，版本/digest 会被忽略，评测始终守护当前 latest base；同一资产的多个候选先按 deterministic optimizer 顺序合并成组合补丁再评测，避免同一次运行先后发布互相覆盖。
- 补丁与发布：`assets.Patch` 是结构化文本操作；发布总是创建新的不可变资产版本，绝不修改旧版本。默认只允许 `prompt`、`skill`、`tool_desc`；`agent`、`profile`、中间件和权限配置不能自动发布。元数据记录 optimizer、原因、信号、候选评测与 baseline 实验 ID；批准者身份由调用方通过 `Provenance` 注入。
- 门禁与目标接线：候选必须在与 baseline 相同的回归数据集上通过 `evals` 门禁，且任何 case 退化或缺失都会拒绝。optimizer 的输入可能含生产环境 untrusted 文本，因此生产门禁应包含间接注入/数据泄漏用例；`Publish`/`Promote` 是宿主显式批准，不视为 optimizer 自动获得发布权。资产如何注入被测 agent 由宿主 `TargetFactory` 决定；当不同候选修改不同资产时，`BaselineTargetFor` 用同一资产的未修改 base bytes 构建对照。CLI 的 `--target` 是可信命令，必须包含 `{asset_file}` 占位符，框架把每个候选对应的 baseline/候选内容分别写成临时文件替换进去；默认只评测 primary prompt 资产，其他 kind/name 的候选保持 proposal-only，除非 `--target-assets` 显式声明目标命令能正确接线（可用 `{asset_kind}`/`{asset_name}` 区分角色）。
- durable：`improve.Improve` 的收集、快照、候选生成、baseline/候选评测和发布都在 durable step 中记录；传入稳定 `RunID` 可中断续跑，成功步骤不会重复执行；资产存储 I/O 等 transient failure 按 durable system error 处理，修复后可重试，而并发 base 变化等业务性拒绝会写入报告。
- 当前不直接创建 GitHub/GitLab PR：资产 git 仓库中的候选版本本身就是可审查提交，CLI 输出报告并用 `candidate` label 标记通过门禁的候选；托管平台 PR 由宿主流水线决定。自动扩大灰度比例和持续监控也未并入本包，路由仍由 P5M1 的 `assets.Router` 负责；本周提供显式 `prod` 发布与 `improve rollback` 回滚。由于无 `prod` 时 Router 会 fallback latest，候选 staging 要求该资产已有 `prod` label；否则先标记当前生产版本，或显式 promote。库防止在已变化的 immutable base 上发布，但 mutable label 的最后移动仍应由宿主发布流程串行化。
- `threads3 train` 支持多轮 `--feedback` 高权重反馈；在终端 stdin 交互时逐轮提示输入反馈。它不是自动修代码 agent，也不生成代码修复 PR。

## 2. 安全加固

### 2.1 威胁模型

| 威胁 | 场景 | 防护 |
|---|---|---|
| 间接 prompt 注入 | 网页、文件、邮件、工具结果里夹带指令 | 污点标记 + 隔离 + 高危动作复核（2.2） |
| 越权工具调用 | 模型调用不该调用的工具或参数 | 策略引擎 + 审批（已有）+ 参数级规则 |
| 数据外泄 | 通过 URL、web_fetch、邮件把敏感数据带出 | 出网白名单 + 污点阻断（2.3） |
| 凭证泄漏 | API key 出现在上下文、日志、工具输出 | 凭证库 + 占位符替换 + 输出脱敏（2.4） |
| 沙箱逃逸 | 执行命令访问宿主文件或网络 | bwrap / Seatbelt（已有）+ 远程沙箱 + 资源限制 |
| 日志篡改 | 事后修改审计记录 | 哈希链 + 签名（2.5） |
| 恶意扩展 | 第三方扩展窃取数据 | 信任 + 签名 + 能力授权（2.6） |

### 2.2 污点与隔离

- 每个 `schema.Block` 增加 `Taint` 元数据：`trusted`（系统、开发者、用户输入）或 `untrusted`（工具结果、网页、文件、子 agent 输出），来源可追溯到工具调用。
- `Taint` 随内容传播：模型在包含 untrusted 内容的上下文里发起的工具调用，标记为"受污染调用"。
- 策略：受污染调用对高危工具（写外部系统、发消息、执行命令、出网）默认要求审批或拒绝；规则可配置。
- 可选 **dual-LLM 模式**：untrusted 内容只交给一个没有工具的"隔离模型"处理，主模型只看到隔离模型产出的结构化结果（变量引用），不直接看到原文。
- 内置检测器（可选扩展）：注入特征检测、不可见字符/同形字检测，命中时降级为 untrusted 并发事件。

### 2.3 出网控制

- 每个工具在 profile 里声明 `egress` 白名单（域名、端口、方法）；`netguard` 在建连时校验（已有 SSRF 防护的扩展）。
- 受污染上下文中，URL 参数里出现高熵字符串或已知敏感值时阻断并告警。

### 2.4 凭证库

```go
type Vault interface {
    Resolve(ctx context.Context, ref string) (Secret, error)   // "vault://github/token"
}
```

- 工具参数和配置里只出现引用（`{{secret:github}}`），在工具执行边界才替换成明文；模型和日志永远看不到明文。
- 工具输出经过脱敏器：已知 secret 值、常见 key 格式替换成 `[secret:NAME]`（现有沙箱 backend 已有类似逻辑，统一到这里）。
- 后端扩展：环境变量、文件、HashiCorp Vault、AWS/GCP Secret Manager、1Password。

### 2.5 审计日志

- 日志条目增加 `prev_hash`（前一条目内容哈希）形成哈希链；周期性写 `checkpoint` 条目，用部署方私钥签名。
- `threads3 audit verify <thread>` 校验链完整性和签名；`audit export` 导出给 SIEM。
- 与阶段 1 的加密存储兼容：哈希计算在加密前的规范化内容上进行。

### 2.6 扩展信任

- 项目级 profile 只有在项目被信任后才加载（复用 `internal/trustpin`，与 hooks 一致）。
- 扩展包签名（cosign / minisign），profile 可以要求 `signed_by`。
- 能力授权：扩展在 manifest 里声明需要的能力（注册工具、拦截 tool/before、读写文件、出网、访问 kv 某些 scope），profile 显式授予；进程外 / WASM 扩展由宿主强制执行，进程内扩展只做声明与审计。

### 2.7 其他

- 资源限制：每次运行的 token、成本、时长、工具调用次数上限（已有 Budget，统一配置入口）。
- 多租户：`serve` 的 Principal 贯穿日志命名空间、kv scope、记忆 scope、凭证访问。
- 安全测试：内置一套间接注入攻击用例集（网页注入、文件注入、工具输出注入、多步外泄），作为 `evals` 数据集随框架发布，CI 跑防护回归。

### 2.8 第 2 周实现边界

本里程碑把安全能力实现为可组合库层，而不是改变所有现有 agent 的默认行为；宿主显式启用，避免把既有确定性语义变成隐式安全策略。

- **污点**：`schema.Block.Taint` 已实现；空值按 `trusted` 兼容旧日志。用户输入沿用旧编码的空 `trusted`（不额外写入 metadata）并保留调用方显式写入的 `untrusted`；工具结果递归标为 `untrusted`；只要模型请求含 untrusted 内容，其 assistant 输出（包括 tool_use）也保守标为 untrusted。`security.Taint` 扫描分支上的 message/injected/context-edit 条目，因此压缩不会洗掉污染状态，且由 untrusted 输入生成的 compaction summary 会继续携带 untrusted；对非 read-only、outside-sandbox 或配置的 glob 工具默认 `ask`，可配置 `deny`。`WarnOnInjection` 是启发式检测并在结果前加警告（本版不另发独立事件），不承诺“未命中即安全”。`Quarantine` 是初版 dual-LLM 隔离：隔离模型输出纯文本事实摘要，尚未实现设计中的结构化变量引用协议。
- **出网**：`tool.Spec.Egress`/`netguard.EgressPolicy` 声明域名、端口、方法；`netguard.Client` 在每个 HTTP round trip（含重定向）强制校验，agent 在 durable 工具执行边界、凭证替换之后扫描输入中的 URL 并强制 spec/override 策略；`security.Egress` 负责安装部署 override，并默认打开污点分支的高熵/凭证状/已知 secret 值 URL 拦截（可显式关闭）。通用扫描只能覆盖输入字面 URL，不能证明工具内部硬编码或二次派生请求安全；网络工具必须同时使用 `netguard` egress transport。`tools/web.Config.Egress` 已接入 web_fetch 的默认 client 与 profile 声明。
- **凭证库**：`vault.Vault`/`Secret` 是核心契约，内置环境变量与文件后端；HashiCorp Vault、云 Secret Manager、1Password 由外部后端实现同一接口，不在主模块引入云 SDK。`agent.Config.Vault` 和 `deep.WithVault` 在 durable tool operation 的 fresh-execution preparation 中解析 `{{secret:name}}`（凭证暂时不可用时不会留下永久失败的 effect，已记录 outcome 重放不再依赖 vault），并在 memoize 前递归精确脱敏；明文不进入 memoized outcome、tool_result 或回调快照。脱敏覆盖本次调用实际解析出的精确值（含 JSON 转义形态），不是任意未知 secret 的证明；live progress/custom 事件不是持久工具结果，工具实现仍不得主动发送明文；内置审批、回调和扩展事件会按已解析精确值脱敏，但自定义中间件若在执行边界前自行持久化输入，仍需遵守同一约束。文件后端用 `os.Root` 限制在 vault 目录内。`tool.Spec.PreserveSecretTemplates` 用于 task/async delegation、interpreter eval、team AgentTool/Transfer 这类把输入当提示词转发的工具：模板保持引用形态，不把凭证解析进子 agent prompt。
- **审计**：`log.Entry.PrevHash`、canonical SHA-256、`log.VerifyChain`/`ExportChain`、thread-bound ed25519 checkpoint、`log.CheckpointingStore` 和 `threads3 audit verify/export/checkpoint` 已实现；fork 继承的祖先 checkpoint 会作为历史数据保留，但只有绑定当前线程 id 的 checkpoint 计入签名验证；fork 需要新的当前线程 checkpoint。哈希在 SQL 加密前的明文 compact JSON 上计算。旧日志空 `prev_hash` 作为迁移基线接受；篡改检测依赖后续 checkpoint 锚定，不能只凭链自身抵抗“整条重写”。CLI 当前读写 JSONL store；SQL store 由调用方用库 API 验证/导出。
- **扩展信任**：profile row 增加 ed25519 签名与 capability grants，`ext.SignRow`/`VerifyRows`/`BuildTrusted`/`BootTrusted` 做准入校验。由于当前扩展是进程内 Go factory、没有可独立签名的动态加载包，本版签名对象是 profile row 的 canonical 内容，而不是 cosign/minisign 包签名；`signed_by` 由 key id 表达。capability 对进程内扩展只做声明/准入/审计，不是隔离边界；进程外或 WASM 强制隔离仍是后续工作。
- **注入用例**：`security.InjectionCases` 覆盖网页、文件、工具输出、多步外泄；`evals.SecurityInjectionDataset` 以评测数据集形式发布。评测 target 必须把 `Input` 放入对应的 untrusted surface，而不是当成可信用户指令。

## 3. 资产管理

### 3.1 资产类型

| 资产 | 内容 |
|---|---|
| `prompt` | 命名的 prompt 段（system 各段、模板） |
| `skill` | SKILL.md 及附件 |
| `agent` | `agent.Definition`（模型、prompt 引用、工具、中间件、策略） |
| `profile` | ext profile 层 |
| `dataset` | 评测数据集 |
| `tool_desc` | 工具描述覆盖 |

### 3.2 版本与引用

```go
type Ref struct {
    Kind, Name string
    Version    string   // 后端分配的不透明版本；"latest" 或空表示最新
    Digest     string   // 内容哈希（sha256），引用时可钉死
}

type Store interface {
    Get(ctx context.Context, ref Ref) (Asset, error)
    Put(ctx context.Context, a Asset, msg string) (Ref, error)
    History(ctx context.Context, kind, name string) ([]Version, error)
    Label(ctx context.Context, ref Ref, label string) error   // "prod", "canary"
}
```

- 后端：git 目录（默认，资产就是专用仓库里的文件，版本 = commit hash，内容 digest 仍是 sha256；需要 git 命令行工具）和 SQL（`database/sql`，版本是每个 `kind/name` 下单调递增的十进制整数；SQLite/PostgreSQL/MySQL 驱动仍在各自子模块）。对象存储作为后续后端，不在第 1 周范围内。
- 资产内容是单份字节流加元数据；skill 附件在第 1 周不单独建模，调用方可以把归档或清单作为内容/元数据存放。
- 为保证 git、SQL 与 Windows 文件系统之间的可移植性，`kind`/`name`/`label`/版本号采用受控 UTF-8 token；`name` 是 200 字节以内的正斜杠层级路径，不允许绝对路径、`.`/`..`、反斜杠、Windows 保留设备名，以及作为独立路径段的 `content`/`asset.json`（按大小写不敏感处理）。提交消息限制为 4 KiB 以内的 UTF-8 文本。
- 现有 `agent.Definition` 新增 `CanonicalJSON()`；agent 资产内容就是这份 canonical JSON，因此任何后端算出的内容 digest 都等于现有 `Definition.Digest()`。
- 运行时记录是显式装配的：`deep.WithAssetRefs(refs...)`（声明式配置 `deep.Config.Assets`）或宿主 `deep/host.Host.AssetRefs` 把已解析、含 digest 的 `Ref` 注入中间件；中间件把 `assets.refs` 条目与每次成功模型响应原子写入同一批日志，主 agent 与进程内 sub-agent 都记录。引用必须先通过 Store/Router 解析成具体版本，`latest` 不允许进日志。宿主托管为独立 engine run 的 child agent 需要宿主在创建 child 时同样注入；第 1 周不做自动跨宿主传播。

### 3.3 灰度与 A/B

- `Label` 指向版本；`assets.Router` 按租户、用户、百分比在 label 间做确定性分流（同一资产 + 租户 + 用户总是落在同一 0–99 桶，避免同一用户抖动）。未命中的流量先回退 `prod`，没有 `prod` 时回退最新版本。
- 路由只返回 digest 钉死的 `Ref`；是否缓存/重建 agent 由宿主决定。第 1 周提供库级路由，不在 `x/serve` 内做自动策略加载或热更新。
- 指标（评测分、用户反馈、成本、时延）按资产版本聚合、`dev` 工作台对比以及自动扩大/回滚属于后续自我改进发布环节，不在第 1 周范围内。

## 4. 多语言 SDK

### 4.1 架构

与 DeepSeek Harness 的 Python SDK 思路一致：**SDK 是协议客户端，不重新实现框架**。

```
Python / TypeScript SDK ──JSON-RPC（stdio 或 WebSocket）──▶ threads3 进程（profile: sdk）
```

- 本地模式：SDK 启动内置的 `threads3` 二进制（随 wheel / npm 包分发，按平台打包），通过 stdio 通信。
- 远程模式：连接 `x/serve` 的 WebSocket JSON-RPC 端点（REST 只承担兼容适配，不承载反向工具调用）。

### 4.2 能力

| 能力 | 说明 |
|---|---|
| 线程与运行 | create / run / stream / resume / reconcile / steer / fork |
| 宿主定义工具 | SDK 侧用装饰器定义工具，执行时 threads3 通过 RPC 回调 SDK 进程（类似 MCP 的反向调用） |
| 事件 | 异步迭代器消费 `agent.Event` |
| 审批 | 回调函数或异步队列处理 Await |
| 扩展 | 选择 profile、追加 patch 文件；不支持在 SDK 里写进程内扩展（可以写进程外扩展） |
| 类型 | 以协议 JSON Schema 为 canonical source 生成 Python（pydantic）/ TS（zod）类型；schema 与 Go wire 类型保持一一对应并由生成物 pin 保证一致 |

### 4.3 示例

```python
from threads3 import Client, tool

@tool
def lookup(order_id: str) -> str:
    return db.get(order_id)

async with Client(profile="sdk", model="anthropic:claude-sonnet-4-5") as c:
    t = await c.threads.create(tools=[lookup])
    async for ev in t.stream("订单 42 到哪了？"):
        if ev.type == "text_delta":
            print(ev.text, end="")
        elif ev.type == "approval":
            await ev.approve()
```

### 4.4 发布与兼容

- 协议带版本号，SDK 与二进制版本对齐；协议 schema 与生成的 pydantic/zod 类型走 pin，协议变更写变更日志。
- 契约测试：同一套 fake model 脚本分别用 Go API、Python SDK、TS SDK 运行，比较同一份 canonical semantic event trace。短暂 model delta 与持久 message 的相对到达顺序属于调度竞态，不作为兼容性语义；输入、工具调用、工具执行、最终文本与结果的语义顺序必须一致。

实现边界（P5M4）：SDK 动态 agent 由 `x/serve` 的 `Config.SDK` 显式启用，反向工具按 external-write/non-idempotent 进入 durable 边界；连接断开后未完成副作用仍走 outcome-unknown/reconcile。SDK 不加载进程内扩展；本里程碑只支持 sdk profile/指令与模型选择，ext YAML patch 叠加不在协议客户端内实现。打包先提供含全部支持平台二进制的 universal wheel/npm 包和无二进制的 `threads3-remote` 纯远程包；按平台 optional dependency 拆包是后续发布工程优化，不影响协议。

## 5. 测试策略

- 自我改进：用合成的失败轨迹验证归因和候选生成；门禁逻辑单测（有退化必拒绝）；灰度回滚的端到端测试。
- 安全：注入攻击数据集 + 外泄用例作为 CI 回归；污点传播单测；凭证从不出现在日志（扫描测试日志与快照）；审计链篡改检测。
- 资产：版本、digest、label 的存储契约测试；运行时 Ref 记录正确性。
- SDK：跨语言契约测试；打包产物在三大平台的安装冒烟测试。

## 6. 里程碑

| 周 | 交付 |
|---|---|
| 1 | 资产存储（git/SQL）、Ref 记录、label 与灰度路由 |
| 2 | 安全：污点、策略、出网、凭证库、审计哈希链；注入用例集（实现边界见 2.8） |
| 3 | 自我改进闭环（信号、归因、4 个 Optimizer、门禁、发布/回滚）；`improve` / `train` 命令 |
| 4 | Python / TypeScript SDK、打包分发、跨语言契约测试；1.0 发布准备 |

## 7. 风险与待决问题

| 风险 / 问题 | 应对 |
|---|---|
| 自动优化把 agent 改坏 | 门禁 + 白名单 + 灰度 + 一键回滚；默认只生成建议 |
| 污点机制误报导致审批过多 | 规则可调；按工具风险分级；统计误报率并在 `dev` 展示 |
| 进程内扩展无法强制能力授权 | 文档明确；高风险场景要求进程外或 WASM 扩展 |
| SDK 打包体积与平台覆盖 | 二进制按平台拆包；提供"仅远程模式"的纯 Python/TS 包 |
| 待决：资产默认存储选 git 还是 SQL | 倾向 git（可审阅、可 PR），服务端部署用 SQL |
| 待决：1.0 的 API 冻结范围 | 已按倾向方案定稿：冻结 `log`、`durable`、`agent`、`deep`、`ext`、`tool`、`model`；`x/*` 继续独立演进（见 `docs/stability.md`） |
