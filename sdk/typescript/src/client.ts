import { spawn, type ChildProcess } from "node:child_process";
import readline from "node:readline";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import WebSocket from "ws";
import { z } from "zod";
import { parseEventData, parseResult, type EventData, type RunResult } from "./types.js";


function bundledBinary(): string | undefined {
  const system = process.platform === "win32" ? "windows" : process.platform;
  if (!["linux", "darwin", "windows"].includes(system)) return undefined;
  const arch = process.arch === "x64" ? "amd64" : process.arch;
  if (!["amd64", "arm64"].includes(arch)) return undefined;
  const name = system === "windows" ? "threads3.exe" : "threads3";
  const candidate = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../bin", `${system}-${arch}`, name);
  return existsSync(candidate) ? candidate : undefined;
}

export class RPCError extends Error {
  code?: number;
  constructor(error: { message?: string; code?: number }) {
    super(error.message ?? "JSON-RPC error");
    this.code = error.code;
  }
}

type PendingCall = { resolve: (v: any) => void; reject: (e: any) => void };

type JsonObject = Record<string, any>;

export interface ToolDefinition<I = any, O = any> {
  name: string;
  description?: string;
  inputSchema?: JsonObject;
  requireApproval?: boolean;
  schema?: z.ZodType<I>;
  execute: (input: I) => Promise<O> | O;
}

export function defineTool<I, O>(def: ToolDefinition<I, O>): ToolDefinition<I, O> {
  return def;
}

function jsonSchema(def: ToolDefinition<any, any>): JsonObject {
  if (def.inputSchema) return def.inputSchema;
  if (def.schema) {
    const zod = z as any;
    if (typeof zod.toJSONSchema === "function") return zod.toJSONSchema(def.schema);
  }
  return { type: "object" };
}

export class Event implements EventData {
  kind!: string;
  agent!: string;
  task!: string;
  index!: number;
  seq!: number;
  delta!: string;
  text!: string;
  tool_call_id!: string;
  tool_name!: string;
  message?: any;
  tool?: any;
  custom?: any;
  result?: RunResult | null;
  [key: string]: any;

  constructor(data: EventData, private readonly thread?: Thread) {
    Object.assign(this, data);
  }

  get type(): string { return this.kind; }

  async approve(answers?: Record<string, any>): Promise<RunResult> {
    if (!this.thread) throw new Error("event is not attached to a thread");
    const pending = this.result?.pending ?? [];
    const finalAnswers = answers ?? Object.fromEntries(pending.filter((p: any) => !p.unknown).map((p: any) => [p.key, true]));
    return this.thread.resume(finalAnswers);
  }
}

interface Transport {
  send(obj: JsonObject): void | Promise<void>;
  close(): Promise<void>;
}

class StdioTransport implements Transport {
  constructor(readonly proc: ChildProcess) {}
  send(obj: JsonObject): void {
    this.proc.stdin!.write(JSON.stringify(obj) + "\n");
  }
  async close(): Promise<void> {
    this.proc.stdin!.end();
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => { this.proc.kill(); resolve(); }, 2000);
      this.proc.once("exit", () => { clearTimeout(timer); resolve(); });
    });
  }
}

class WSTransport implements Transport {
  constructor(readonly ws: WebSocket) {}
  async send(obj: JsonObject): Promise<void> {
    await new Promise<void>((resolve, reject) => this.ws.send(JSON.stringify(obj), (err) => err ? reject(err) : resolve()));
  }
  async close(): Promise<void> {
    await new Promise<void>((resolve) => { this.ws.once("close", () => resolve()); this.ws.close(); });
  }
}

export interface ClientOptions {
  url?: string;
  token?: string;
  binary?: string;
  model?: string;
  profile?: string;
  instructions?: string;
  fakeScript?: string;
  approvalHandler?: (pending: any[]) => Promise<Record<string, any>> | Record<string, any>;
}

export class Threads {
  constructor(readonly client: Client) {}
  async create(opts: { agent?: string; id?: string; tools?: ToolDefinition[]; model?: string; instructions?: string } = {}): Promise<Thread> {
    const params: JsonObject = { agent: opts.agent ?? "", id: opts.id ?? "" };
    const specs = [];
    const definitions = new Map<string, ToolDefinition>();
    for (const t of opts.tools ?? []) {
      definitions.set(t.name, t);
      specs.push({ name: t.name, description: t.description ?? "", input_schema: jsonSchema(t), ...(t.requireApproval ? { require_approval: true } : {}) });
    }
    if (opts.model || !opts.agent) params.model = opts.model ?? "";
    if (opts.instructions) params.instructions = opts.instructions;
    if (specs.length) params.tools = specs;
    const res = await this.client.call("threads.create", params);
    const agentName = res.agent ?? opts.agent ?? "";
    if (definitions.size !== 0) this.client.agentTools.set(agentName, definitions);
    return new Thread(this.client, res.id, agentName);
  }
  async get(id: string): Promise<any> {
    return this.client.call("threads.get", { id });
  }
}

export class Thread {
  constructor(readonly client: Client, readonly id: string, readonly agent: string = "") {}

  async run(prompt: string): Promise<RunResult> {
    const res = await this.client.call("runs.create", { agent: this.agent, thread: this.id, prompt });
    const out = parseResult(res?.result ?? res);
    if (!out) throw new Error("missing run result");
    return out;
  }

  async *stream(prompt: string, opts: { from?: number } = {}): AsyncGenerator<Event> {
    yield* this.streamWithApprovals(this.streamCall("runs.stream", { agent: this.agent, thread: this.id, prompt }, opts.from));
  }

  private async *streamWithApprovals(events: AsyncGenerator<Event>): AsyncGenerator<Event> {
    const streams = [events];
    try {
      while (streams.length !== 0) {
        const step = await streams[streams.length - 1].next();
        if (step.done) {
          streams.pop();
          continue;
        }
        const ev = step.value;
        yield ev;
        if (ev.type === "approval" && this.client.approvalHandler && ev.result) {
          const answers = await this.client.approvalHandler(ev.result.pending);
          if (!answers || Object.keys(answers).length === 0) return;
          streams.push(this.resumeStream(answers));
        }
      }
    } finally {
      await Promise.allSettled(streams.map((stream) => stream.return(undefined)));
    }
  }

  private async *streamCall(method: string, params: JsonObject, from?: number): AsyncGenerator<Event> {
    const streamId = "sdk-" + randomUUID();
    const q = this.client.registerStream(streamId);
    const call = this.client.call(method, { ...params, stream_id: streamId, ...(from == null ? {} : { from }) });
    let callError: any;
    let callDone = false;
    const callState = call.then(() => { callDone = true; }, (e) => { callError = e; callDone = true; });
    try {
      while (true) {
        let raw: any;
        if (q.size !== 0 || callDone) {
          if (q.size === 0) {
            if (callError) throw callError;
            return;
          }
          raw = await q.take();
        } else {
          raw = await Promise.race([
            q.take(),
            callState.then(() => undefined),
          ]);
          if (raw === undefined) {
            if (callError) throw callError;
            if (q.size === 0) return;
            continue;
          }
        }
        const ev = new Event(parseEventData(raw), this);
        yield ev;
        if (ev.type === "result" || ev.type === "approval") break;
      }
      await call;
    } finally {
      this.client.unregisterStream(streamId);
    }
  }

  async resume(answers: Record<string, any>): Promise<RunResult> {
    const res = await this.client.call("threads.resume", { agent: this.agent, thread: this.id, answers });
    const out = parseResult(res);
    if (!out) throw new Error("missing resume result");
    return out;
  }

  async *resumeStream(answers: Record<string, any>, opts: { from?: number } = {}): AsyncGenerator<Event> {
    yield* this.streamCall("threads.resume", { agent: this.agent, thread: this.id, answers, stream: true }, opts.from);
  }

  async reconcile(key: string, applied: boolean, result?: any, note = "", writeID = "", effectID = ""): Promise<RunResult> {
    const verdict: JsonObject = { applied, note };
    if (result !== undefined) verdict.result = result;
    if (writeID) verdict.write_id = writeID;
    if (effectID) verdict.effect_id = effectID;
    const res = await this.client.call("threads.reconcile", { agent: this.agent, thread: this.id, key, verdict });
    const out = parseResult(res);
    if (!out) throw new Error("missing reconcile result");
    return out;
  }

  async reconcileBackground(key: string, applied: boolean, result?: any, note = "", writeID = "", effectID = ""): Promise<string> {
    const verdict: JsonObject = { applied, note };
    if (result !== undefined) verdict.result = result;
    if (writeID) verdict.write_id = writeID;
    if (effectID) verdict.effect_id = effectID;
    const res = await this.client.call("threads.reconcile", { agent: this.agent, thread: this.id, key, background: true, verdict });
    if (typeof res.run !== "string" || !res.run) throw new Error("missing reconcile run id");
    return res.run;
  }

  async steer(text: string): Promise<void> {
    await this.client.call("threads.steer", {
      thread: this.id,
      messages: [{ id: "steer-" + randomUUID(), role: "user", content: [{ type: "text", text }], created_at: "0001-01-01T00:00:00Z" }],
    });
  }

  async fork(at = "", newId = ""): Promise<Thread> {
    const res = await this.client.call("threads.fork", { thread: this.id, at, id: newId });
    return new Thread(this.client, res.id, this.agent);
  }
}

class AsyncQueue<T> {
  private values: T[] = [];
  get size(): number { return this.values.length; }
  private waiters: ((v: T) => void)[] = [];
  push(v: T): void {
    const w = this.waiters.shift();
    if (w) w(v); else this.values.push(v);
  }
  take(): Promise<T> {
    const v = this.values.shift();
    if (v !== undefined) return Promise.resolve(v);
    return new Promise((resolve) => this.waiters.push(resolve));
  }
}

export class Client {
  readonly threads = new Threads(this);
  readonly agentTools = new Map<string, Map<string, ToolDefinition>>();
  readonly approvalHandler?: ClientOptions["approvalHandler"];
  protocol = 0;
  private transport?: Transport;
  private pending = new Map<string, PendingCall>();
  private streams = new Map<string, AsyncQueue<any>>();
  private nextID = 0;
  private proc?: ChildProcess;
  private ws?: WebSocket;

  constructor(readonly options: ClientOptions = {}) {
    this.approvalHandler = options.approvalHandler;
  }

  static async connect(options: ClientOptions = {}): Promise<Client> {
    const c = new Client(options);
    await c.connect();
    return c;
  }

  async connect(): Promise<void> {
    if ((this.options.profile ?? "sdk") !== "sdk") throw new Error("only the sdk profile is available in protocol-client mode");
    if (this.options.url) {
      const headers: Record<string, string> = {};
      if (this.options.token) headers.Authorization = "Bearer " + this.options.token;
      this.ws = new WebSocket(this.options.url, { headers });
      await new Promise<void>((resolve, reject) => {
        this.ws!.once("open", () => resolve());
        this.ws!.once("error", reject);
      });
      this.ws.on("message", (data) => this.handleMessage(JSON.parse(data.toString())));
      this.ws.on("close", () => this.failAll(new Error("threads3 websocket closed")));
      this.transport = new WSTransport(this.ws);
    } else {
      const binary = this.options.binary ?? process.env.THREADS3_BIN ?? bundledBinary() ?? "threads3";
      const args = ["sdk"];
      if (this.options.model) args.push("--model", this.options.model);
      if (this.options.instructions) args.push("--instructions", this.options.instructions);
      if (this.options.fakeScript) args.push("--fake-script", this.options.fakeScript);
      this.proc = spawn(binary, args, { stdio: ["pipe", "pipe", "ignore"] });
      const lines = readline.createInterface({ input: this.proc.stdout! });
      lines.on("line", (line) => this.handleMessage(JSON.parse(line)));
      this.proc!.on("exit", () => this.failAll(new Error("threads3 process exited")));
      this.transport = new StdioTransport(this.proc!);
    }
    const hello = await this.call("sdk.hello", {});
    this.protocol = Number(hello.protocol ?? 0);
    if (this.protocol !== 1) throw new Error(`unsupported threads3 SDK protocol ${this.protocol}`);
  }

  async close(): Promise<void> {
    await this.transport?.close();
  }

  async [Symbol.asyncDispose](): Promise<void> { await this.close(); }

  private handleMessage(msg: any): void {
    if (msg.method === "sdk.tool") {
      void this.handleTool(msg);
      return;
    }
    if (msg.method === "run.event") {
      const params = msg.params;
      if (params?.stream_id) this.streams.get(params.stream_id)?.push(params.event);
      return;
    }
    if (msg.id == null) return;
    const key = JSON.stringify(msg.id);
    const p = this.pending.get(key);
    if (!p) return;
    this.pending.delete(key);
    if (msg.error) p.reject(new RPCError(msg.error)); else p.resolve(msg.result);
  }

  private failAll(err: Error): void {
    for (const p of this.pending.values()) p.reject(err);
    this.pending.clear();
  }

  async call(method: string, params: any): Promise<any> {
    if (!this.transport) throw new Error("client is not connected");
    const id = `ts-${++this.nextID}`;
    const promise = new Promise<any>((resolve, reject) => this.pending.set(JSON.stringify(id), { resolve, reject }));
    await this.transport.send({ jsonrpc: "2.0", id, method, params });
    return promise;
  }

  registerStream(id: string): AsyncQueue<any> {
    const q = new AsyncQueue<any>();
    this.streams.set(id, q);
    return q;
  }

  unregisterStream(id: string): void { this.streams.delete(id); }

  private async handleTool(msg: any): Promise<void> {
    const params = msg.params ?? {};
    let result: JsonObject;
    try {
      const def = this.agentTools.get(params.agent ?? "")?.get(params.name);
      if (!def) throw new Error(`unknown SDK tool ${params.name}`);
      const input = def.schema ? def.schema.parse(params.input ?? {}) : (params.input ?? {});
      const value = await def.execute(input);
      result = typeof value === "object" && value !== null && "content" in value
        ? value as JsonObject
        : { content: [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value) }] };
    } catch (err) {
      result = { content: [{ type: "text", text: err instanceof Error ? err.message : String(err) }], is_error: true };
    }
    await this.transport!.send({ jsonrpc: "2.0", id: msg.id, result });
  }
}
