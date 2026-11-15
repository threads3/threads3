"""LangGraph side of agentkit.BenchmarkLongThread: one invocation of N
tool-call turns of a model→tools loop (add_messages, ToolNode, in-memory
saver, scripted model), per-turn time (compare with
`go test -bench LongThread ./agentkit/`).

    .venv/bin/python longthread.py
"""
import time
from typing import Annotated, TypedDict

from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode


@tool
def echo(q: str) -> str:
    """echo"""
    return "ok " + q


class State(TypedDict):
    messages: Annotated[list, add_messages]


def build(n):
    script = iter(
        [AIMessage(content="Let me check that for you, one moment.",
                   tool_calls=[{"id": f"c{j}", "name": "echo", "args": {"q": "some query text"}}]) for j in range(n)]
        + [AIMessage(content="done")])

    def model(s):
        return {"messages": [next(script)]}

    def route(s):
        return "tools" if s["messages"][-1].tool_calls else END

    g = StateGraph(State)
    g.add_node("model", model)
    g.add_node("tools", ToolNode([echo]))
    g.add_edge(START, "model")
    g.add_conditional_edges("model", route, ["tools", END])
    g.add_edge("tools", "model")
    return g.compile(checkpointer=InMemorySaver())


def main():
    for n in (50, 200, 800):
        app = build(n)
        start = time.perf_counter()
        res = app.invoke({"messages": [HumanMessage("go")]},
                         {"configurable": {"thread_id": "t"}, "recursion_limit": 4 * n + 20})
        per = (time.perf_counter() - start) / n
        assert res["messages"][-1].content == "done"
        print(f"long thread turns={n}: {per * 1e6:.0f} us/turn")


if __name__ == "__main__":
    main()
