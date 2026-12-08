from __future__ import annotations

from typing import Any, Optional

from pydantic import PrivateAttr

from .types_generated import (
    BlockWire,
    EventWire,
    MessageWire,
    PendingWire,
    RunResultWire,
    UsageWire,
)

Usage = UsageWire
Block = BlockWire
Message = MessageWire
Pending = PendingWire
RunResult = RunResultWire


class Event(EventWire):
    _thread: Any = PrivateAttr(default=None)

    @property
    def type(self) -> str:
        return self.kind

    async def approve(self, answers: Optional[dict[str, Any]] = None) -> RunResult:
        if self._thread is None:
            raise RuntimeError("event is not attached to a thread")
        if self.result is None:
            raise RuntimeError("event does not carry a run result")
        if answers is None:
            answers = {p.key: True for p in self.result.pending if not p.unknown}
        return await self._thread.resume(answers)


_EVENT_KEYS = {
    "Kind": "kind",
    "Agent": "agent",
    "Task": "task",
    "Index": "index",
    "Seq": "seq",
    "Delta": "delta",
    "Text": "text",
    "ToolCallID": "tool_call_id",
    "ToolName": "tool_name",
    "Message": "message",
    "Tool": "tool",
    "Custom": "custom",
    "Result": "result",
}

_RESULT_KEYS = {
    "Thread": "thread",
    "Status": "status",
    "Message": "message",
    "Usage": "usage",
    "Messages": "messages",
    "Pending": "pending",
    "Output": "output",
}


def normalize_keys(value: Any, mapping: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {mapping.get(k, k): normalize_keys(v, mapping) for k, v in value.items()}
    if isinstance(value, list):
        return [normalize_keys(v, mapping) for v in value]
    return value


def parse_result(value: Any) -> Optional[RunResult]:
    if value is None:
        return None
    return RunResult.model_validate(normalize_keys(value, _RESULT_KEYS))


def parse_event(value: dict[str, Any], thread: Any = None) -> Event:
    data = normalize_keys(value, _EVENT_KEYS)
    if data.get("result") is not None:
        data["result"] = parse_result(data["result"])
    ev = Event.model_validate(data)
    ev._thread = thread
    if ev.kind == "result" and ev.result is not None and ev.result.status == "paused" and ev.result.pending:
        ev.kind = "approval"
    return ev
