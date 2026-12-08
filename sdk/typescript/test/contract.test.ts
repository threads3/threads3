import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { z } from "zod";
import { Client, defineTool } from "../src/index.js";

const root = path.resolve(path.dirname(new URL(import.meta.url).pathname), "../../../..");
const contract = path.join(root, "sdk", "contract");

function compactBlock(block: any): any {
  const out: any = { type: block.type };
  for (const key of ["text", "tool_call_id", "tool_name", "input"]) {
    const value = block[key];
    if (value !== undefined && value !== null && value !== "" && (key !== "input" || value !== undefined)) {
      if (key !== "input" || Object.keys(value ?? {}).length === 0 || value) out[key] = value;
    }
  }
  if (block.content?.length) out.blocks = block.content.map(compactBlock);
  return out;
}

function compactEvent(ev: any): any {
  if (ev.kind === "text_delta" || ev.kind === "tool_call_delta") {
    const out: any = { kind: ev.kind, delta: ev.delta ?? "" };
    if (ev.tool_call_id) out.tool_call_id = ev.tool_call_id;
    if (ev.tool_name) out.tool_name = ev.tool_name;
    if (ev.text && ev.kind === "text_delta") out.text = ev.text;
    return out;
  }
  if (ev.kind === "tool_start" || ev.kind === "tool_result") {
    const raw = ev.tool ?? {};
    const tool: any = { id: raw.id ?? "", name: raw.name ?? "" };
    if (raw.input !== undefined) tool.input = raw.input;
    if (raw.output) tool.output = raw.output;
    if (raw.is_error) tool.is_error = true;
    return { kind: ev.kind, tool };
  }
  if (ev.kind === "message") {
    return {
      kind: ev.kind,
      message: {
        role: ev.message.role,
        ...(ev.message.stop_reason ? { stop_reason: ev.message.stop_reason } : {}),
        blocks: (ev.message.content ?? []).map(compactBlock),
      },
    };
  }
  if (ev.kind === "result") {
    const blocks = ev.result?.message?.content ?? [];
    return { kind: ev.kind, status: ev.result?.status, text: blocks.filter((b: any) => b.type === "text").map((b: any) => b.text ?? "").join("") };
  }
  return { kind: ev.kind };
}


function rankEvent(ev: any): number {
  if (ev.kind === "message") {
    const msg = ev.message;
    const first = msg.blocks?.[0] ?? {};
    if (msg.role === "user" && first.type === "text") return 0;
    if (msg.role === "assistant" && msg.stop_reason === "tool_use") return 2;
    if (msg.role === "user" && first.type === "tool_result") return 6;
    if (msg.role === "assistant" && msg.stop_reason === "end_turn") return 8;
  }
  if (ev.kind === "tool_call_delta") return ev.delta ? 3 : 1;
  if (ev.kind === "tool_start") return 4;
  if (ev.kind === "tool_result") return 5;
  if (ev.kind === "text_delta") return 7;
  if (ev.kind === "result" || ev.kind === "approval") return 9;
  return 50;
}

function canonical(events: any[]): any[] {
  return events.map((ev, i) => [ev, i] as const).sort((a, b) => rankEvent(a[0]) - rankEvent(b[0]) || a[1] - b[1]).map(([ev]) => ev);
}

async function main() {
  const binary = process.env.THREADS3_BIN;
  if (!binary) {
    console.log("THREADS3_BIN is not set; skipping contract test");
    return;
  }
  const tmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-contract-"));
  const oldConfig = process.env.THREADS3_CONFIG_DIR;
  process.env.THREADS3_CONFIG_DIR = tmp;
  const events: any[] = [];
  try {
    const client = await Client.connect({ binary, model: "fake", fakeScript: path.join(contract, "basic.fake.json") });
    try {
      const lookup = defineTool({
        name: "lookup",
        schema: z.object({}),
        execute: async () => "tool-answer",
      });
      const thread = await client.threads.create({ tools: [lookup], model: "fake" });
      for await (const ev of thread.stream("hi")) events.push(compactEvent(ev));
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(tmp, { recursive: true, force: true });
  }
  const expected = JSON.parse(readFileSync(path.join(contract, "basic.events.json"), "utf8"));
  assert.deepEqual(canonical(events), expected);

  const approvalTmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-approval-"));
  process.env.THREADS3_CONFIG_DIR = approvalTmp;
  try {
    const approvals: any[] = [];
    const client = await Client.connect({
      binary,
      model: "fake",
      fakeScript: path.join(contract, "basic.fake.json"),
      approvalHandler: (pending) => {
        approvals.push(...pending);
        return Object.fromEntries(pending.map((p) => [p.key, true]));
      },
    });
    try {
      const lookup = defineTool({ name: "lookup", schema: z.object({}), requireApproval: true, execute: async () => "tool-answer" });
      const thread = await client.threads.create({ tools: [lookup], model: "fake" });
      const approvalEvents: any[] = [];
      for await (const ev of thread.stream("hi")) approvalEvents.push(ev);
      assert.equal(approvals.length, 1);
      assert.ok(approvalEvents.some((ev) => ev.kind === "approval"));
      const final = approvalEvents.at(-1);
      assert.equal(final.result?.status, "ready");
      assert.equal(final.result?.message?.content?.[0]?.text, "done");
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(approvalTmp, { recursive: true, force: true });
  }

  const multiTmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-multi-approval-"));
  process.env.THREADS3_CONFIG_DIR = multiTmp;
  try {
    const script = [
      { message: { id: "first", role: "assistant", stop_reason: "tool_use", content: [{ type: "tool_use", tool_call_id: "call-1", tool_name: "lookup", input: {} }], created_at: "2026-01-01T00:00:00Z" } },
      { message: { id: "second", role: "assistant", stop_reason: "tool_use", content: [{ type: "tool_use", tool_call_id: "call-2", tool_name: "lookup", input: {} }], created_at: "2026-01-01T00:00:01Z" } },
      { message: { id: "final", role: "assistant", stop_reason: "end_turn", content: [{ type: "text", text: "done" }], created_at: "2026-01-01T00:00:02Z" } },
    ];
    const fakeScript = path.join(multiTmp, "two-tools.fake.json");
    writeFileSync(fakeScript, JSON.stringify(script));
    const approvals: any[] = [];
    const client = await Client.connect({
      binary,
      model: "fake",
      fakeScript,
      approvalHandler: (pending) => {
        approvals.push(...pending);
        return Object.fromEntries(pending.map((p) => [p.key, true]));
      },
    });
    try {
      const lookup = defineTool({ name: "lookup", schema: z.object({}), requireApproval: true, execute: async () => "tool-answer" });
      const thread = await client.threads.create({ tools: [lookup], model: "fake" });
      const multiEvents: any[] = [];
      for await (const ev of thread.stream("hi")) multiEvents.push(ev);
      assert.equal(approvals.length, 2);
      const final = multiEvents.at(-1);
      assert.equal(final.result?.status, "ready");
      assert.equal(final.result?.message?.content?.[0]?.text, "done");
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(multiTmp, { recursive: true, force: true });
  }


  const emptyApprovalTmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-empty-approval-"));
  process.env.THREADS3_CONFIG_DIR = emptyApprovalTmp;
  try {
    const client = await Client.connect({ binary, model: "fake", fakeScript: path.join(contract, "basic.fake.json"), approvalHandler: () => ({}) });
    try {
      const lookup = defineTool({ name: "lookup", schema: z.object({}), requireApproval: true, execute: async () => "tool-answer" });
      const thread = await client.threads.create({ tools: [lookup], model: "fake" });
      const emptyApprovalEvents: any[] = [];
      for await (const ev of thread.stream("hi")) emptyApprovalEvents.push(ev);
      assert.equal(emptyApprovalEvents.filter((ev) => ev.kind === "approval").length, 1);
      assert.notEqual(emptyApprovalEvents.at(-1)?.kind, "result");
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(emptyApprovalTmp, { recursive: true, force: true });
  }


  const earlyExitTmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-early-exit-"));
  process.env.THREADS3_CONFIG_DIR = earlyExitTmp;
  try {
    const client = await Client.connect({ binary, model: "fake", fakeScript: path.join(contract, "basic.fake.json") });
    try {
      const lookup = defineTool({ name: "lookup", schema: z.object({}), execute: async () => "tool-answer" });
      const thread = await client.threads.create({ tools: [lookup], model: "fake" });
      for await (const ev of thread.stream("hi")) {
        void ev;
        break;
      }
      assert.equal((client as any).streams.size, 0);
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(earlyExitTmp, { recursive: true, force: true });
  }

  const errorTmp = mkdtempSync(path.join(tmpdir(), "threads3-ts-error-"));
  process.env.THREADS3_CONFIG_DIR = errorTmp;
  try {
    const client = await Client.connect({ binary, model: "fake", fakeScript: path.join(contract, "basic.fake.json") });
    try {
      const failing = defineTool({ name: "lookup", schema: z.object({}), execute: async () => { throw new Error("host failure"); } });
      const thread = await client.threads.create({ tools: [failing], model: "fake" });
      const errorEvents: any[] = [];
      for await (const ev of thread.stream("hi")) errorEvents.push(ev);
      assert.ok(errorEvents.some((ev) => ev.kind === "tool_result" && ev.tool?.is_error));
    } finally {
      await client.close();
    }
  } finally {
    if (oldConfig == null) delete process.env.THREADS3_CONFIG_DIR; else process.env.THREADS3_CONFIG_DIR = oldConfig;
    rmSync(errorTmp, { recursive: true, force: true });
  }
  console.log("typescript contract ok");
}

await main();
