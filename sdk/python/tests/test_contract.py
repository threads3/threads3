import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path

from threads3 import Client, tool

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = ROOT / "sdk" / "contract"


def compact_block(block):
    out = {"type": block.get("type")}
    for key in ("text", "tool_call_id", "tool_name", "input"):
        value = block.get(key)
        if value not in (None, "", {}):
            out[key] = value
        elif key == "input" and value == {}:
            out[key] = value
    nested = block.get("content") or []
    if nested:
        out["blocks"] = [compact_block(b) for b in nested]
    return out


def compact_event(ev):
    data = ev.model_dump() if hasattr(ev, "model_dump") else ev
    kind = data["kind"]
    if kind in ("text_delta", "tool_call_delta"):
        out = {"kind": kind, "delta": data.get("delta", "")}
        if data.get("tool_call_id"):
            out["tool_call_id"] = data["tool_call_id"]
        if data.get("tool_name"):
            out["tool_name"] = data["tool_name"]
        if data.get("text") and kind == "text_delta":
            out["text"] = data["text"]
        return out
    if kind in ("tool_start", "tool_result"):
        raw = dict(data.get("tool") or {})
        tool = {"id": raw.get("id", ""), "name": raw.get("name", "")}
        if raw.get("input") is not None:
            tool["input"] = raw["input"]
        if raw.get("output"):
            tool["output"] = raw["output"]
        if raw.get("is_error"):
            tool["is_error"] = True
        return {"kind": kind, "tool": tool}
    if kind == "message":
        msg = data["message"]
        return {"kind": kind, "message": {
            "role": msg["role"],
            **({"stop_reason": msg["stop_reason"]} if msg.get("stop_reason") else {}),
            "blocks": [compact_block(b) for b in msg.get("content", [])],
        }}
    if kind == "result":
        text = ""
        if data.get("result") and data["result"].get("message"):
            blocks = data["result"]["message"].get("content", [])
            text = "".join(b.get("text", "") for b in blocks if b.get("type") == "text")
        return {"kind": kind, "status": data["result"]["status"], "text": text}
    return {"kind": kind}


def rank_event(ev):
    if ev["kind"] == "message":
        msg = ev["message"]
        first = (msg.get("blocks") or [{}])[0]
        if msg["role"] == "user" and first.get("type") == "text":
            return 0
        if msg["role"] == "assistant" and msg.get("stop_reason") == "tool_use":
            return 2
        if msg["role"] == "user" and first.get("type") == "tool_result":
            return 6
        if msg["role"] == "assistant" and msg.get("stop_reason") == "end_turn":
            return 8
    if ev["kind"] == "tool_call_delta":
        return 1 if not ev.get("delta") else 3
    if ev["kind"] == "tool_start":
        return 4
    if ev["kind"] == "tool_result":
        return 5
    if ev["kind"] == "text_delta":
        return 7
    if ev["kind"] in ("result", "approval"):
        return 9
    return 50


def canonical(events):
    return sorted(events, key=rank_event)


class ContractTest(unittest.IsolatedAsyncioTestCase):
    async def test_basic_events(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")
        expected = json.loads((CONTRACT / "basic.events.json").read_text())

        @tool
        def lookup() -> str:
            return "tool-answer"

        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(CONTRACT / "basic.fake.json")) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    events = canonical([compact_event(ev) async for ev in thread.stream("hi")])
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old
        self.assertEqual(events, expected)

    async def test_approval_resume(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")

        @tool(require_approval=True)
        def lookup() -> str:
            return "tool-answer"

        approvals = []

        def approve(pending):
            approvals.extend(pending)
            return {p.key: True for p in pending}

        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(CONTRACT / "basic.fake.json"), approval_handler=approve) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    events = [ev async for ev in thread.stream("hi")]
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old
        self.assertEqual(len(approvals), 1)
        self.assertIn("approval", [ev.kind for ev in events])
        self.assertEqual(events[-1].result.status, "ready")
        self.assertEqual(events[-1].result.message.content[0].text, "done")


    async def test_approval_handler_continues_across_multiple_pauses(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")

        @tool(require_approval=True)
        def lookup() -> str:
            return "tool-answer"

        approvals = []

        def approve(pending):
            approvals.extend(pending)
            return {p.key: True for p in pending}

        script = [
            {"message": {"id": "first", "role": "assistant", "stop_reason": "tool_use", "content": [{"type": "tool_use", "tool_call_id": "call-1", "tool_name": "lookup", "input": {}}], "created_at": "2026-01-01T00:00:00Z"}},
            {"message": {"id": "second", "role": "assistant", "stop_reason": "tool_use", "content": [{"type": "tool_use", "tool_call_id": "call-2", "tool_name": "lookup", "input": {}}], "created_at": "2026-01-01T00:00:01Z"}},
            {"message": {"id": "final", "role": "assistant", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}], "created_at": "2026-01-01T00:00:02Z"}},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            fake_script = Path(tmp) / "two-tools.fake.json"
            fake_script.write_text(json.dumps(script))
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(fake_script), approval_handler=approve) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    events = [ev async for ev in thread.stream("hi")]
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old
        self.assertEqual(len(approvals), 2)
        self.assertEqual(events[-1].result.status, "ready")
        self.assertEqual(events[-1].result.message.content[0].text, "done")


    async def test_empty_approval_answers_leave_run_paused(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")

        @tool(require_approval=True)
        def lookup() -> str:
            return "tool-answer"

        before_tasks = set(asyncio.all_tasks())
        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(CONTRACT / "basic.fake.json"), approval_handler=lambda pending: {}) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    events = [ev async for ev in thread.stream("hi")]
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old
        await asyncio.sleep(0)
        leaked = [task for task in asyncio.all_tasks() - before_tasks if not task.done()]
        self.assertFalse(leaked)
        self.assertEqual([ev.kind for ev in events].count("approval"), 1)
        self.assertNotEqual(events[-1].kind, "result")


    async def test_closing_stream_unregisters_stream_queue(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")

        @tool
        def lookup() -> str:
            return "tool-answer"

        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(CONTRACT / "basic.fake.json")) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    stream = thread.stream("hi")
                    await anext(stream)
                    await stream.aclose()
                    self.assertFalse(client._streams)
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old

    async def test_tool_exception_is_business_error_result(self):
        binary = os.environ.get("THREADS3_BIN")
        if not binary:
            self.skipTest("THREADS3_BIN is not set")

        @tool
        def lookup() -> str:
            raise RuntimeError("host failure")

        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("THREADS3_CONFIG_DIR")
            os.environ["THREADS3_CONFIG_DIR"] = tmp
            try:
                async with Client(binary=binary, model="fake", fake_script=str(CONTRACT / "basic.fake.json")) as client:
                    thread = await client.threads.create(tools=[lookup], model="fake")
                    events = [ev async for ev in thread.stream("hi")]
            finally:
                if old is None:
                    os.environ.pop("THREADS3_CONFIG_DIR", None)
                else:
                    os.environ["THREADS3_CONFIG_DIR"] = old
        tool_results = [ev for ev in events if ev.kind == "tool_result"]
        self.assertTrue(tool_results)
        self.assertTrue(any(ev.tool is not None and ev.tool.is_error for ev in tool_results))


if __name__ == "__main__":
    unittest.main()
