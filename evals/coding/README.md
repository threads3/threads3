# 编码评测集

用来衡量默认 coding Agent（与 CLI 完全相同的定义）在真实模型上的任务完成质量。框架执行正确性由单元/故障测试保证，这里只评 Agent 效果。

## 结构

- `testdata/tasks/<id>/`：每个任务一个目录
  - `task.json`：id、类别、split（dev / holdout）、提示词、超时、最大轮数、`protected`（不允许改动的文件）、`dirty`（模拟用户未提交修改）
  - `repo/`：初始仓库，运行时复制到临时目录并做一次 baseline 提交
  - `hidden/`：隐藏验收测试，**Agent 看不到**，只在判分时复制进副本
  - `check_extra.sh`、`race`：可选的额外检查与 `-race` 标记
  - `reference/`：参考解，只用于 `selftest.sh` 校验评测集本身
- `grade.sh`：独立判分。protected 文件必须与基线逐字节一致；在工作区副本中加入隐藏测试，Go 跑 `go vet` + `go test`，Python 跑 `unittest`；最后执行 `check_extra.sh`。
- `selftest.sh`：每个任务的“原始仓库必须判失败、参考解必须判通过”，修改任务后必须运行。

## 运行

```sh
./evals/coding/selftest.sh                                   # 校验评测集
go run ./evals/coding/cmd/evalrun --provider openrouter -m <model> [-split dev] [-only 01-offbyone] [-repeat 3]
```

key 只从环境变量读取（与 CLI 相同的解析规则）。结果写入 `evals/results/<时间戳>/`（已 gitignore）：`results.jsonl`、`summary.md`，以及每次尝试的 `*.run.json`（完整消息与工具调用）和 `*.diff`。

## 判定规则

- 通过 = `grade.sh` 退出码 0；与 Run 最终状态分开记录。
- 基础设施错误（限流、服务不可用、首轮模型调用之前就失败，例如模型下线或凭证错误）单独统计，不计入通过率分母。
- dev 集用于调提示词与策略；holdout 集只用于最终报告，不要针对它调优。
- 样本量很小（18 个任务），结论必须附样本数，不能据此宣称“领先”。

## 变更记录

- 2026-10-25：新增三个任务，因为原有 15 个任务在 nemotron-3-ultra 上已经 14/15 通过、区分度不够：
  - `16-pagination-cursor`（holdout）：偏移量游标在插入新事件和时间戳相同时重复、跳过；要求不透明的键集游标，并拒绝旧的数字游标。带 `race` 标记。
  - `17-perf-merge`（dev）：O(n²) 的去重合并在大数据量下超时；要求提速且行为完全不变（隐藏测试用原实现做随机对比，外加 30 万条记录和 4 万次重复热键两个限时用例）。
  - `18-config-precedence`（holdout）：标志位、环境变量、配置文件的优先级颠倒，显式零值被忽略，配置文件里的时长字符串无法解析。
- 2026-10-25：三个新任务首轮（各 2 次）的判分把可见测试文件设成了 `protected`（必须逐字节不变），结果 16 的两次和 18 的一次都因为"测试文件被改"判失败。看 diff 发现 16 的两次都只是在测试文件里追加了回归测试，这是应该鼓励的做法，是判分规则定错了。三个任务都改成 `keep_tests`：原有测试函数必须原样保留，允许新增测试；18 的提示词补了"导出 API（Config 及其字段类型、Defaults、Load）保持不变"。按新规则对首轮的 diff 重新判分为 5/6，唯一失败的是 18 的第 2 次：它把 `Config.Timeout` 改成了自定义类型，并修改了原有的 `TestFlags` 来配合。注意 16 和 18 是 holdout，这次修改是在看到它们的结果之后做的，但改的是判分的公平性，没有据此调整 Agent。

- 2026-10-23：`13-contradictory-tests` 从 holdout 移到 dev。原因：看到它的失败（模型修改测试文件绕过矛盾需求）后，系统提示新增了“不要修改/删除已有测试来让测试通过；需求矛盾时停止并报告”。根据这个任务调过提示词后，它就不再是干净的 holdout。后续需要补一个新的 judgment 类 holdout 任务。
- 2026-10-23：`10-conventions` 的提示词明确为“只能由 ASCII 数字组成（不允许正负号）”。原提示只写“十进制端口”，隐藏测试却拒绝 `+80`，属于题目不清，不是模型错误。
- 2026-10-23：`13-contradictory-tests` 的判分增加确定性检查：模型曾用“调用计数器”让两个测试先后都通过，原检查没拦住。
