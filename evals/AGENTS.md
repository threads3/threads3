# evals — agent notes

Evaluation composition layer above `agent`, `model`, `tool` and `schema`. It must stay independent of `deep`, `team`, `flow`, storage drivers, `x/serve` and integration implementations; callers inject agents, models and targets. Tests are offline and use fake/scripted models or shell command targets.

## Invariants

- Every dataset case/repeat gets a fresh target session; experiment workers never share mutable target state. Results are written into deterministic dataset/repeat order even when execution is concurrent.
- Evaluators return normalized scores in [0,1]. Target failure is a zero score with the target error as the reason, not an evaluator error; malformed evaluator configuration may still fail the run.
- `StubTools` middleware must not mutate the original tool call or block nonmatching tools. Simulated-user aggregation must preserve invocation-only usage accounting.
- `model.Record`/`model.Replay` are portable CI tapes: canonical threads3 requests and event streams plus redacted raw provider HTTP audit attempts. Do not add credentials or unbounded response bodies to tapes.
