import { z } from "zod";
import {
  BlockWireSchema,
  EventWireSchema,
  MessageWireSchema,
  PendingWireSchema,
  RunResultWireSchema,
  UsageWireSchema,
} from "./types_generated.js";

export const UsageSchema = UsageWireSchema;
export const BlockSchema = BlockWireSchema;
export const MessageSchema = MessageWireSchema;
export const PendingSchema = PendingWireSchema;
export const RunResultSchema = RunResultWireSchema;
export const EventSchema = EventWireSchema;

export type Usage = z.infer<typeof UsageSchema>;
export type RunResult = z.infer<typeof RunResultSchema>;
export type EventData = z.infer<typeof EventSchema>;

const eventKeys: Record<string, string> = {
  Kind: "kind", Agent: "agent", Task: "task", Index: "index", Seq: "seq",
  Delta: "delta", Text: "text", ToolCallID: "tool_call_id", ToolName: "tool_name",
  Message: "message", Tool: "tool", Custom: "custom", Result: "result",
};
const resultKeys: Record<string, string> = {
  Thread: "thread", Status: "status", Message: "message", Usage: "usage",
  Messages: "messages", Pending: "pending", Output: "output",
};

function normalize(value: any, mapping: Record<string, string>): any {
  if (Array.isArray(value)) return value.map((v) => normalize(v, mapping));
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [mapping[k] ?? k, normalize(v, mapping)]));
  }
  return value;
}

export function parseResult(value: any): RunResult | null {
  if (value == null) return null;
  return RunResultSchema.parse(normalize(value, resultKeys));
}

export function parseEventData(value: any): EventData {
  const data = normalize(value, eventKeys);
  if (data.result != null) data.result = parseResult(data.result);
  const ev = EventSchema.parse(data);
  if (ev.kind === "result" && ev.result?.status === "paused" && ev.result.pending.length > 0) ev.kind = "approval";
  return ev;
}
