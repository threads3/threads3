# Historical LangGraph comparison benchmarks

These notes archive the v0.4.x kernel/agentkit comparison measurements. The Go kernel and agentkit packages were removed in v0.5.0, so the old Go benchmark commands no longer exist; durable-core benchmarks need to be rewritten against `durable`, `agent` and `flow` before publishing new comparisons.

The Python reference scripts (`fanout.py`, `longthread.py`) remain in this directory for methodology comparison:

```sh
python3 -m venv /tmp/lgvenv && /tmp/lgvenv/bin/pip install langgraph==1.0.2 langgraph-prebuilt==1.0.2
/tmp/lgvenv/bin/python tools/bench/fanout.py
/tmp/lgvenv/bin/python tools/bench/longthread.py
```

Numbers depend on the machine; compare both sides on the same one.

Apple M3, 2026-11-22 (LangGraph 1.0.2 on Python 3.14 vs v0.4.x threads3; Go: `-benchtime 2-3s -count 3`, median of three):

| | LangGraph | threads3 v0.4.x |
|---|---|---|
| fan-out, µs per task (10 / 50 / 200 tasks) | 191 / 119 / 148 | 6 / 6 / 12 |
| long thread, µs per turn (50 / 200 / 800 turns) | 886 / 1577 / 4546 | 46 / 70 / 96 |

Durable v0.4.x threads (SQLite WAL, every outcome fsync'd): fan-out ~0.10–0.12 ms per task; long thread ~0.39–0.47 ms per turn — durability added ~0.1–0.4 ms per recorded step.

## Historical checkpoint vs session-log persistence

`BenchmarkLongThreadPersisted` in v0.4.x compared checkpoint and session-log persistence on the same SQLite store. Apple M3, 2026-12, `-benchtime 1s -count 2`:

| µs per turn | 50 turns | 200 turns |
|---|---|---|
| kernel checkpoints (storesaver) | ~440–455 | ~364 |
| thread log (WithSessionStore) | ~541–561 | ~450–454 |

The v0.4.x thread log cost roughly 1.2x the checkpoint path per turn — the price of append-only entries carrying branches, audit and per-entry encryption, written through ownership-checked lease transactions. These numbers are historical context only and are not measurements of the v0.5.0 durable core.
