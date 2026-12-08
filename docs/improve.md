# Self-improvement and asset rollout

Package `improve` turns production evidence into reviewed, versioned prompt, skill and tool-description updates. A run follows the same boundary as the rest of threads3: the host owns agent construction and deployment; the library owns durable evidence processing, candidate evaluation and immutable asset publication.

## Signals

Hosts record explicit feedback as `improve.signal` entries with `improve.AppendSignal`. Positive feedback also marks the surrounding trajectory as approved training evidence; do not mark conversations positive when their user or assistant content must not be copied into reusable prompt or skill assets. `improve.Collect` scans threads whose log metadata names the agent and also derives tool-error and approval-rejection evidence from tool results. Cost, latency, guardrail and offline evaluation policies are host-specific, so hosts convert those facts into explicit signals when they want them included.

## Improvement runs

`improve.Improve` executes collection, attribution, optimizer proposals, baseline and candidate evaluations, and publication as durable steps. Pass a stable `Config.RunID` to resume an interrupted run without repeating completed target evaluations or publication steps.

The built-in optimizers are:

- `PromptRewriter`: corrective prompt guidance from negative feedback and failures.
- `ToolDescriber`: pre-call guidance for tools with repeated errors or rejections.
- `SkillDistiller`: a reusable skill from successful trajectories.
- `FewShotSelector`: successful examples added to the prompt.

Optimizers return structured `assets.Patch` operations. Built-in optimizer asset fields select only kind/name; their versions or digests are ignored, and evaluation always guards the current latest base. Custom optimizers must have every pre-existing asset they may patch listed in `Config.AssetRefs`; this lets the run reject stale writes when the asset changes concurrently. They never mutate an existing asset version. `PublishCandidate` stores a new content-addressed version and moves a label; by default only `prompt`, `skill` and `tool_desc` are publishable. Because rollout fallback may use the latest version when no `prod` label exists, staging under `candidate` requires an existing `prod` label for that asset; otherwise label the current production version first or explicitly promote with the `prod` label.

## Evaluation gate

Automatic publication requires a regression dataset, evaluators, a baseline target and a candidate `TargetFactory`. Because optimizer input can contain untrusted production text, production gates should include indirect-prompt-injection and data-leakage regression cases; `Publish`/`Promote` are explicit host decisions, not implicit optimizer approval. When one target command wires whichever asset a candidate modifies, use `BaselineTargetFor` so each candidate is compared with the exact unpatched bytes of the same asset. Candidates are rejected when the gate fails, when any baseline case regresses, or when baseline cases are missing. Without this evaluation triple the run is proposal-only even if `Publish` is set.

The CLI exposes the same contract through a trusted command:

```sh
threads3 improve \
  --agent support \
  --since 7d \
  --dataset evals/support.jsonl \
  --target './run-support-eval --prompt-file {asset_file}' \
  --publish
```

`{asset_file}` is required so the baseline and candidate asset bytes are genuinely part of each evaluation. For every candidate the CLI runs both sides: the exact unpatched base bytes and the patched candidate bytes. Use `--promote` only when the command represents an approved production deployment path. `threads3 improve rollback --kind prompt --name support/system` moves `prod` to the previous immutable version. When the CLI initializes or uses a local asset repository without an effective git author identity, it sets repository-local `threads3 improve <improve@threads3.local>` authorship so immutable candidate commits can be created.

## Training feedback

`threads3 train --agent support --iterations 5` repeats improvement iterations. `--feedback` adds high-weight human feedback. Explicit training feedback may be copied into the deterministic prompt guidance because the operator supplied it for that purpose; an interactive terminal is also prompted once per iteration. Training does not modify source code or open code-fix pull requests.
