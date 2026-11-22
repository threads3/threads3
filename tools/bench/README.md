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

Apple M3, 2026-11-15 (LangGraph 1.0.2 vs this tree):

| | LangGraph | threads3 |
|---|---|---|
| fan-out, µs per task (10 / 50 / 200 tasks) | 292 / 185 / 241 | 10 / 10 / 18 |
| long thread, µs per turn (50 / 200 / 800 turns) | 1390 / 2553 / 8840 | 76 / 93 / 218 |

On the same machine, durable threads (saver=sqlite, WAL, every outcome
fsync'd): fan-out ~0.12–0.15 ms per task; long thread ~0.31 ms per turn —
roughly 10–15× the in-memory cost, i.e. durability adds ~0.1–0.3 ms per
recorded step.
