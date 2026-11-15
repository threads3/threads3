"""LangGraph side of kernel.BenchmarkFanout: one superstep of N parallel
Send tasks on the in-memory saver, per-task time (compare with
`go test -bench Fanout ./kernel/`).

    python -m venv .venv && .venv/bin/pip install langgraph==1.0.2
    .venv/bin/python fanout.py
"""
import operator
import time
from typing import Annotated, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send


class State(TypedDict):
    out: Annotated[list, operator.add]
    arg: int


def build(n):
    g = StateGraph(State)
    g.add_node("start", lambda s: {})
    g.add_node("work", lambda s: {"out": [s["arg"]]})
    g.add_edge(START, "start")
    g.add_conditional_edges("start", lambda s: [Send("work", {"arg": i, "out": []}) for i in range(n)], ["work"])
    g.add_edge("work", END)
    return g.compile(checkpointer=InMemorySaver())


def main():
    for n in (10, 50, 200):
        app = build(n)
        runs = max(3, 2000 // n)
        start = time.perf_counter()
        for i in range(runs):
            res = app.invoke({"out": [], "arg": 0}, {"configurable": {"thread_id": f"t{i}"}})
            assert len(res["out"]) == n
        per = (time.perf_counter() - start) / (runs * n)
        print(f"fanout tasks={n}: {per * 1e6:.1f} us/task")


if __name__ == "__main__":
    main()
