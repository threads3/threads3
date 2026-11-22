# LangGraph comparison benchmarks

The Python halves of the kernel / agentkit benchmarks, same graphs on
LangGraph's in-memory saver. The Go benchmarks take a `saver=` dimension:
`saver=memory` (the kernel alone, comparable to LangGraph's in-memory
saver) and `saver=sqlite` (durable threads — every task outcome fsync'd
as it ends), so the price of durability is measured too.

| Go | Python |
|---|---|
| `go test -run '^$' -bench Fanout ./kernel/` | `fanout.py` |
| `go test -run '^$' -bench LongThread ./agentkit/` | `longthread.py` |

```sh
python3 -m venv /tmp/lgvenv && /tmp/lgvenv/bin/pip install langgraph==1.0.2 langgraph-prebuilt==1.0.2
/tmp/lgvenv/bin/python tools/bench/fanout.py
/tmp/lgvenv/bin/python tools/bench/longthread.py
```

Numbers depend on the machine; compare both sides on the same one.

Apple M3, 2026-11-22 (LangGraph 1.0.2 on Python 3.14 vs this tree; Go: `-benchtime 2-3s -count 3`, median of three):

| | LangGraph | threads3 |
|---|---|---|
| fan-out, µs per task (10 / 50 / 200 tasks) | 191 / 119 / 148 | 6 / 6 / 12 |
| long thread, µs per turn (50 / 200 / 800 turns) | 886 / 1577 / 4546 | 46 / 70 / 96 |

Durable threads (saver=sqlite, WAL, every outcome fsync'd): fan-out ~0.10–0.12 ms
per task; long thread ~0.39–0.47 ms per turn — durability adds
~0.1–0.4 ms per recorded step. Allocation per long thread is linear in its
turns (segmented checkpoints: 800 turns ≈ 24 MB).
