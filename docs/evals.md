# Evaluation and regression

`evals` is the prototype evaluation layer for agents, tasks, workflows and arbitrary functions. Datasets are versionable JSONL files; experiments run each case/repeat in an isolated target session and evaluator scores are normalized to 0–1.

```go
ds, err := evals.LoadDataset("testdata/support.jsonl")
exp, err := evals.Run(ctx, evals.Config{
    Dataset: ds,
    Target:  evals.AgentTarget(agent),
    Evaluators: []evals.Evaluator{
        evals.ExactMatch(),
        evals.ExpectedJSONSchema(),
        evals.Trajectory(evals.Subset),
        evals.ToolAccuracy(),
        evals.LLMJudge(judge, "Is the answer accurate?"),
        evals.Cost(0.02),
        evals.Latency(5 * time.Second),
    },
    Concurrency: 8,
    Repeats:     3,
})
cmp := evals.Compare(baseline, exp)
```

Dataset lines contain `id`, `input`, optional `expected.text`, `expected.tools`, `expected.json_schema`, and `labels`/`tags`. `TargetFunc` adapts a text function; `OutputTargetFunc` adapts structured output; `AgentTarget` creates a fresh durable thread per case/repeat and prices invocation-scoped usage through `model.PriceTable`.

## Capture and replay

`threads3 evals capture [--entry ID] THREAD OUTPUT.jsonl` derives a candidate regression case from the active branch shown by the dev API: the latest user text becomes input, the following assistant text becomes the expected answer, and intervening tool uses become the expected trajectory. Review and edit the generated JSONL before committing it; first-version capture is single-turn and does not encode earlier conversation context into the string input. The embedded dev UI tree view has a **加入数据集** button that downloads the same candidate JSONL for human review.

`model.Record(model, dir)` starts a fresh local tape containing canonical threads3 requests and event streams plus credential-redacted provider HTTP attempts captured by `model.CaptureDo`. `model.Replay(dir)` replays the canonical responses offline, consuming entries in order and reporting a request diff on mismatch. Raw provider HTTP is audit evidence; portable replay uses the normalized threads3 stream so it works across providers.

`evals.StubTools` replaces selected side-effecting tools through agent middleware. `evals.SimulatedUser(model, persona, goal, maxTurns).Wrap(target)` drives multi-turn conversational targets.

## CI gate

`.threads3/evals.yaml`:

```yaml
suites:
  - dataset: testdata/support.jsonl
    target: go run ./evalsupport
    evaluators: [exact_match, trajectory, tool_accuracy, cost]
    gate: {min_score: 0.85, max_regressions: 0, max_cost_usd: 2.0, max_latency_ms: 5000}
    concurrency: 4
    repeats: 1
    baseline: testdata/baseline-experiment.json
    output: testdata/current-experiment.json
```

For CLI use, `target` is a trusted shell command. It receives the case input on stdin and prints the answer on stdout. For cost or structured-output accounting it may instead print a JSON `evals.Result` object such as `{"text":"answer","cost_usd":0.001,"cost_known":true}`. Go applications use the richer `evals.Target` API directly. Evaluator names are `exact_match`, `json_schema` (uses each case schema), `trajectory`, `trajectory_exact`, `tool_accuracy`, `cost`, `latency`, and `llm_judge` (`judge_model` plus optional `judge_criteria`).

Run:

```sh
threads3 evals ci --junit evals.xml --markdown evals.md
```

The command writes JUnit XML and a Markdown summary and exits nonzero when a gate fails. `latency` scoring is a per-case threshold; aggregate p50/p95 latency is reported in the experiment summary and `gate.max_latency_ms` checks p95. `max_regressions` compares against `baseline` when one is configured.
