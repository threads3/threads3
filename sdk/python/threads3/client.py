from __future__ import annotations

import asyncio
import inspect
import json
import os
import platform
import shutil
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any, Optional

import websockets

from .types import Event, RunResult, parse_event, parse_result

_PROTOCOL = 1


def _schema_for_type(tp: Any) -> dict[str, Any]:
    origin = getattr(tp, "__origin__", None)
    if tp in (str, inspect.Signature.empty) or tp is Any:
        return {"type": "string"} if tp is str else {}
    if tp is bool:
        return {"type": "boolean"}
    if tp is int:
        return {"type": "integer"}
    if tp is float:
        return {"type": "number"}
    if tp in (dict,) or origin is dict:
        return {"type": "object"}
    if tp in (list,) or origin is list:
        return {"type": "array"}
    return {}


def infer_input_schema(fn: Callable[..., Any]) -> dict[str, Any]:
    sig = inspect.signature(fn)
    properties: dict[str, Any] = {}
    required: list[str] = []
    hints = inspect.get_annotations(fn, eval_str=True) if hasattr(inspect, "get_annotations") else {}
    for name, p in sig.parameters.items():
        if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
            raise TypeError("threads3 tools cannot use *args or **kwargs")
        properties[name] = _schema_for_type(hints.get(name, p.annotation))
        if p.default is inspect.Signature.empty:
            required.append(name)
    return {"type": "object", "properties": properties, "required": required, "additionalProperties": False}


def bundled_binary() -> Optional[str]:
    system = {"Linux": "linux", "Darwin": "darwin", "Windows": "windows"}.get(platform.system())
    machine = platform.machine().lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(machine)
    if not system or not arch:
        return None
    name = "threads3.exe" if system == "windows" else "threads3"
    path = os.path.join(os.path.dirname(__file__), "bin", f"{system}-{arch}", name)
    return path if os.path.exists(path) else None


class Tool:
    def __init__(self, fn: Callable[..., Any], *, name: Optional[str] = None, description: Optional[str] = None, input_schema: Optional[dict[str, Any]] = None, require_approval: bool = False):
        self.fn = fn
        self.name = name or fn.__name__
        self.description = description if description is not None else inspect.getdoc(fn) or ""
        self.input_schema = input_schema or infer_input_schema(fn)
        self.require_approval = require_approval

    def spec(self) -> dict[str, Any]:
        out = {"name": self.name, "description": self.description, "input_schema": self.input_schema}
        if self.require_approval:
            out["require_approval"] = True
        return out

    async def execute(self, input_value: Any) -> Any:
        kwargs = input_value if isinstance(input_value, dict) else {}
        out = self.fn(**kwargs)
        if inspect.isawaitable(out):
            out = await out
        return out

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)


def tool(fn: Optional[Callable[..., Any]] = None, *, name: Optional[str] = None, description: Optional[str] = None, input_schema: Optional[dict[str, Any]] = None, require_approval: bool = False) -> Any:
    def wrap(f: Callable[..., Any]) -> Tool:
        return Tool(f, name=name, description=description, input_schema=input_schema, require_approval=require_approval)
    return wrap(fn) if fn is not None else wrap


class RPCError(RuntimeError):
    def __init__(self, error: dict[str, Any]):
        super().__init__(error.get("message", "JSON-RPC error"))
        self.code = error.get("code")


class _Transport:
    async def send(self, obj: dict[str, Any]) -> None: raise NotImplementedError
    async def recv(self) -> Optional[dict[str, Any]]: raise NotImplementedError
    async def close(self) -> None: raise NotImplementedError


class _StdioTransport(_Transport):
    def __init__(self, proc: asyncio.subprocess.Process):
        self.proc = proc

    async def send(self, obj: dict[str, Any]) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(obj, separators=(",", ":")).encode() + b"\n")
        await self.proc.stdin.drain()

    async def recv(self) -> Optional[dict[str, Any]]:
        assert self.proc.stdout is not None
        line = await self.proc.stdout.readline()
        if not line:
            return None
        return json.loads(line)

    async def close(self) -> None:
        if self.proc.stdin is not None:
            self.proc.stdin.close()
        try:
            await asyncio.wait_for(self.proc.wait(), 2)
        except asyncio.TimeoutError:
            self.proc.kill()
            await self.proc.wait()


class _WebSocketTransport(_Transport):
    def __init__(self, ws: Any):
        self.ws = ws

    async def send(self, obj: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(obj, separators=(",", ":")))

    async def recv(self) -> Optional[dict[str, Any]]:
        data = await self.ws.recv()
        if data is None:
            return None
        return json.loads(data)

    async def close(self) -> None:
        await self.ws.close()


class Threads:
    def __init__(self, client: "Client"):
        self.client = client

    async def create(self, *, agent: str = "", id: str = "", tools: Optional[list[Any]] = None, model: str = "", instructions: str = "") -> "Thread":
        specs = []
        definitions = {}
        for t in tools or []:
            td = t if isinstance(t, Tool) else Tool(t)
            definitions[td.name] = td
            specs.append(td.spec())
        params: dict[str, Any] = {"agent": agent, "id": id}
        if model or not agent:
            params["model"] = model
        if instructions:
            params["instructions"] = instructions
        if specs:
            params["tools"] = specs
        res = await self.client._call("threads.create", params)
        agent_name = res.get("agent", agent)
        if definitions:
            self.client._agent_tools[agent_name] = definitions
        return Thread(self.client, res["id"], agent_name)

    async def get(self, id: str) -> dict[str, Any]:
        return await self.client._call("threads.get", {"id": id})


class Thread:
    def __init__(self, client: "Client", id: str, agent: str = ""):
        self.client = client
        self.id = id
        self.agent = agent

    async def run(self, prompt: str) -> RunResult:
        res = await self.client._call("runs.create", {"agent": self.agent, "thread": self.id, "prompt": prompt})
        out = parse_result(res.get("result") if isinstance(res, dict) and "result" in res else res)
        assert out is not None
        return out

    def stream(self, prompt: str, *, from_seq: Optional[int] = None) -> AsyncIterator[Event]:
        events = self._stream_call("runs.stream", {"agent": self.agent, "thread": self.id, "prompt": prompt}, from_seq)
        return self._stream_with_approvals(events)

    async def _stream_with_approvals(self, events: AsyncIterator["Event"]) -> AsyncIterator["Event"]:
        streams = [events]
        try:
            while streams:
                try:
                    ev = await anext(streams[-1])
                except StopAsyncIteration:
                    streams.pop()
                    continue
                yield ev
                if ev.type == "approval" and self.client.approval_handler is not None and ev.result is not None:
                    answers = self.client.approval_handler(ev.result.pending)
                    if inspect.isawaitable(answers):
                        answers = await answers
                    if not answers:
                        return
                    streams.append(self.resume_stream(answers))
        finally:
            closers = [stream.aclose() for stream in streams if hasattr(stream, "aclose")]
            if closers:
                await asyncio.gather(*closers, return_exceptions=True)

    async def _stream_call(self, method: str, params: dict[str, Any], from_seq: Optional[int]) -> AsyncIterator[Event]:
        stream_id = "sdk-" + uuid.uuid4().hex
        params = dict(params)
        params["stream_id"] = stream_id
        if from_seq is not None:
            params["from"] = from_seq
        queue = self.client._register_stream(stream_id)
        task = asyncio.create_task(self.client._call(method, params))
        try:
            while True:
                get = asyncio.create_task(queue.get())
                done, _ = await asyncio.wait({get, task}, return_when=asyncio.FIRST_COMPLETED)
                if get in done:
                    raw = get.result()
                    ev = parse_event(raw, self)
                    yield ev
                    if ev.type in ("result", "approval"):
                        break
                    continue
                get.cancel()
                exc = task.exception()
                if exc:
                    raise exc
                break
            if not task.done():
                await task
            else:
                exc = task.exception()
                if exc:
                    raise exc
        finally:
            self.client._unregister_stream(stream_id)
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def resume(self, answers: dict[str, Any]) -> RunResult:
        res = await self.client._call("threads.resume", {"agent": self.agent, "thread": self.id, "answers": answers})
        out = parse_result(res)
        assert out is not None
        return out

    def resume_stream(self, answers: dict[str, Any], *, from_seq: Optional[int] = None) -> AsyncIterator[Event]:
        params = {"agent": self.agent, "thread": self.id, "answers": answers, "stream": True}
        return self._stream_call("threads.resume", params, from_seq)

    async def reconcile(self, key: str, applied: bool, result: Any = None, note: str = "", write_id: str = "", effect_id: str = "") -> RunResult:
        verdict: dict[str, Any] = {"applied": applied, "note": note}
        if result is not None:
            verdict["result"] = result
        if write_id:
            verdict["write_id"] = write_id
        if effect_id:
            verdict["effect_id"] = effect_id
        res = await self.client._call("threads.reconcile", {"agent": self.agent, "thread": self.id, "key": key, "verdict": verdict})
        out = parse_result(res)
        assert out is not None
        return out

    async def reconcile_background(self, key: str, applied: bool, result: Any = None, note: str = "", write_id: str = "", effect_id: str = "") -> str:
        verdict: dict[str, Any] = {"applied": applied, "note": note}
        if result is not None:
            verdict["result"] = result
        if write_id:
            verdict["write_id"] = write_id
        if effect_id:
            verdict["effect_id"] = effect_id
        res = await self.client._call("threads.reconcile", {"agent": self.agent, "thread": self.id, "key": key, "background": True, "verdict": verdict})
        run = res.get("run")
        if not isinstance(run, str) or not run:
            raise RuntimeError("missing reconcile run id")
        return run

    async def steer(self, text: str) -> None:
        await self.client._call("threads.steer", {"thread": self.id, "messages": [{"id": "steer-" + uuid.uuid4().hex, "role": "user", "content": [{"type": "text", "text": text}], "created_at": "0001-01-01T00:00:00Z"}]})

    async def fork(self, at: str = "", new_id: str = "") -> "Thread":
        res = await self.client._call("threads.fork", {"thread": self.id, "at": at, "id": new_id})
        return Thread(self.client, res["id"], self.agent)


class Client:
    def __init__(self, *, url: Optional[str] = None, token: Optional[str] = None, binary: Optional[str] = None, model: str = "", profile: str = "sdk", instructions: str = "", fake_script: str = "", approval_handler: Optional[Callable[[Any], Any]] = None):
        self.url = url
        self.token = token
        self.binary = binary or os.environ.get("THREADS3_BIN") or bundled_binary() or shutil.which("threads3") or "threads3"
        self.model = model
        self.profile = profile
        self.instructions = instructions
        self.fake_script = fake_script
        self.approval_handler = approval_handler
        self.threads = Threads(self)
        self._transport: Optional[_Transport] = None
        self._reader: Optional[asyncio.Task] = None
        self._pending: dict[str, asyncio.Future] = {}
        self._streams: dict[str, asyncio.Queue] = {}
        self._agent_tools: dict[str, dict[str, Tool]] = {}
        self._next = 0
        self.protocol: Optional[int] = None

    async def __aenter__(self) -> "Client":
        await self.connect()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def connect(self) -> None:
        if self.profile != "sdk":
            raise ValueError("only the sdk profile is available in protocol-client mode")
        if self.url:
            headers = {}
            if self.token:
                headers["Authorization"] = "Bearer " + self.token
            ws = await websockets.connect(self.url, additional_headers=headers, max_size=8 * 1024 * 1024)
            self._transport = _WebSocketTransport(ws)
        else:
            args = [self.binary, "sdk"]
            if self.model:
                args += ["--model", self.model]
            if self.instructions:
                args += ["--instructions", self.instructions]
            if self.fake_script:
                args += ["--fake-script", self.fake_script]
            proc = await asyncio.create_subprocess_exec(*args, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, limit=64 * 1024 * 1024)
            self._transport = _StdioTransport(proc)
        self._reader = asyncio.create_task(self._read_loop())
        hello = await self._call("sdk.hello", {})
        self.protocol = int(hello.get("protocol", 0))
        if self.protocol != _PROTOCOL:
            raise RuntimeError(f"unsupported threads3 SDK protocol {self.protocol}")

    async def close(self) -> None:
        if self._reader:
            self._reader.cancel()
        if self._transport:
            await self._transport.close()

    async def _read_loop(self) -> None:
        assert self._transport is not None
        while True:
            try:
                msg = await self._transport.recv()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._fail_all(exc)
                return
            if msg is None:
                self._fail_all(RuntimeError("threads3 connection closed"))
                return
            if msg.get("method") == "sdk.tool":
                asyncio.create_task(self._handle_tool(msg))
                continue
            if msg.get("method") == "run.event":
                params = msg.get("params")
                if isinstance(params, dict) and "stream_id" in params:
                    q = self._streams.get(params["stream_id"])
                    if q is not None:
                        q.put_nowait(params.get("event"))
                continue
            ident = msg.get("id")
            key = json.dumps(ident, separators=(",", ":")) if ident is not None else ""
            fut = self._pending.pop(key, None)
            if fut is not None and not fut.done():
                if "error" in msg and msg["error"] is not None:
                    fut.set_exception(RPCError(msg["error"]))
                else:
                    fut.set_result(msg.get("result"))

    def _fail_all(self, exc: BaseException) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._pending.clear()

    async def _call(self, method: str, params: Any) -> Any:
        assert self._transport is not None
        self._next += 1
        ident = f"py-{self._next}"
        key = json.dumps(ident)
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._pending[key] = fut
        try:
            await self._transport.send({"jsonrpc": "2.0", "id": ident, "method": method, "params": params})
            return await fut
        finally:
            self._pending.pop(key, None)

    def _register_stream(self, stream_id: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self._streams[stream_id] = q
        return q

    def _unregister_stream(self, stream_id: str) -> None:
        self._streams.pop(stream_id, None)

    async def _handle_tool(self, msg: dict[str, Any]) -> None:
        assert self._transport is not None
        params = msg.get("params") or {}
        name = params.get("name", "")
        try:
            td = self._agent_tools.get(params.get("agent", ""), {}).get(name)
            if td is None:
                raise KeyError(f"unknown SDK tool {name}")
            value = await td.execute(params.get("input") or {})
            result = self._tool_result(value)
        except Exception as exc:
            result = {"content": [{"type": "text", "text": str(exc)}], "is_error": True}
        await self._transport.send({"jsonrpc": "2.0", "id": msg.get("id"), "result": result})

    @staticmethod
    def _tool_result(value: Any) -> dict[str, Any]:
        if isinstance(value, dict) and "content" in value:
            return value
        if isinstance(value, str):
            text = value
        else:
            text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        return {"content": [{"type": "text", "text": text}]}
