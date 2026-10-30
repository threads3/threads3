package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// ProbeResult is one debugging call (§7.2 debug).
type ProbeResult struct {
	Hook      string               `json:"hook"`
	Request   json.RawMessage      `json:"request"`
	Response  string               `json:"response,omitempty"`
	Decision  json.RawMessage      `json:"decision,omitempty"`
	Required  []runtime.Permission `json:"required_permissions,omitempty"`
	Missing   []runtime.Permission `json:"missing_permissions,omitempty"`
	LatencyMS int64                `json:"latency_ms"`
	Error     string               `json:"error,omitempty"`
}

// sampleCall is the model call the samples are built from.
func sampleCall() *runtime.ModelCall {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	msg := func(role schema.Role, blocks ...schema.Block) schema.Message {
		return schema.Message{Role: role, CreatedAt: at, Content: blocks}
	}
	c := &runtime.ModelCall{RunID: "run_sample", TaskID: "task_sample", Turn: 2,
		Request: &model.Request{System: "你是一个客服助手。",
			Tools: []model.ToolDef{{Name: "lookup_order", Description: "查询订单", InputSchema: json.RawMessage(`{"type":"object"}`)}}}}
	c.SetHistory([]runtime.HistoryMessage{
		{Seq: 1, Message: msg(schema.RoleUser, schema.Block{Type: schema.BlockText, Text: "我的订单 A1024 到哪了？"})},
		{Seq: 2, Message: msg(schema.RoleAssistant, schema.Block{Type: schema.BlockToolUse, ToolCallID: "call_1", ToolName: "lookup_order", Input: json.RawMessage(`{"order_id":"A1024"}`)})},
		{Seq: 3, Message: msg(schema.RoleUser, schema.Block{Type: schema.BlockToolResult, ToolCallID: "call_1",
			Content: []schema.Block{{Type: schema.BlockText, Text: "已发货，预计明天送达，联系电话 13800138000"}}})},
	})
	c.Definition.Model = "default"
	return c
}

func sampleToolCall() *runtime.ToolCall {
	return &runtime.ToolCall{RunID: "run_sample", TaskID: "task_sample", CallID: "call_sample",
		Spec: tool.Spec{Name: "lookup_order", Effect: tool.EffectReadOnly}, Input: json.RawMessage(`{"order_id":"A1024"}`)}
}

// SampleData is the data a hook sends for the built-in sample, within
// the middleware's scope.
func (m *Middleware) SampleData(hook string) map[string]any {
	switch hook {
	case HookBeforeAgent, HookBeforeModel:
		return m.modelData(sampleCall())
	case HookAfterModel:
		data := map[string]any{"turn": 2, "reply": "您的订单已发货，预计明天送达。", "tool_calls": []wireBlock{}}
		if msgs, _ := m.messagesData(sampleCall().History()); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
			data["messages"] = msgs
		}
		return data
	case HookPrepareToolCall, HookBeforeToolCall:
		return m.toolData(sampleToolCall())
	case HookAfterToolCall:
		data := m.toolData(sampleToolCall())
		data["is_error"] = false
		if m.Spec.Scope.ToolResult {
			data["result"] = "已发货，预计明天送达"
		}
		return data
	case HookAfterAgent:
		data := map[string]any{"status": "succeeded"}
		if m.Spec.Scope.RunResult {
			data["result"] = "您的订单已发货，预计明天送达。"
		}
		return data
	}
	return map[string]any{}
}

// decisionFor returns an empty decision of hook and the permissions a
// decoded one needs.
func decisionFor(hook string) (any, func() []runtime.Permission) {
	switch hook {
	case HookBeforeAgent, HookBeforeModel:
		d := &modelDecision{}
		return d, func() []runtime.Permission {
			var out []runtime.Permission
			if d.Finish != nil {
				out = append(out, runtime.PermFinishRun)
			}
			if d.RouteModel != "" {
				out = append(out, runtime.PermRouteModel)
			}
			if d.FoldHistory != nil {
				out = append(out, runtime.PermHistoryEdit)
			}
			return out
		}
	case HookAfterModel:
		d := &replyDecision{}
		return d, func() []runtime.Permission {
			var out []runtime.Permission
			if d.Verdict == "retry" {
				out = append(out, runtime.PermRejectReply)
			}
			if d.ReplaceText != nil {
				out = append(out, runtime.PermEditReply)
			}
			return out
		}
	case HookPrepareToolCall:
		d := &inputDecision{}
		return d, func() []runtime.Permission {
			if len(d.Input) > 0 {
				return []runtime.Permission{runtime.PermPrepareInput}
			}
			return nil
		}
	case HookBeforeToolCall:
		return &guardDecision{}, func() []runtime.Permission { return nil }
	case HookAfterToolCall:
		return &resultDecision{}, func() []runtime.Permission { return nil }
	case HookAfterAgent:
		return &struct{}{}, func() []runtime.Permission { return []runtime.Permission{runtime.PermNetwork} }
	}
	return &struct{}{}, func() []runtime.Permission { return nil }
}

// Probe calls the service once for hook with data (nil = the sample),
// marked as a simulation, and reports the request sent, the response, the
// decoded decision and the permissions it would need against perms.
// Nothing is applied and no breaker is touched.
func (m *Middleware) Probe(ctx context.Context, hook string, data map[string]any, perms runtime.Permissions) ProbeResult {
	res := ProbeResult{Hook: hook}
	if !slices.Contains(SupportedHooks, hook) {
		res.Error = fmt.Sprintf("钩子 %q 不支持", hook)
		return res
	}
	if data == nil {
		data = m.SampleData(hook)
	}
	key := ""
	switch hook {
	case HookBeforeAgent, HookBeforeModel, HookAfterModel:
		key = "2"
	case HookPrepareToolCall, HookBeforeToolCall, HookAfterToolCall:
		key = "call_sample"
	}
	req := &Request{Protocol: Protocol, Hook: hook, Delivery: Delivery(m.Spec, hook, "run_sample", key, data),
		Middleware: MiddlewareRef{m.Spec.ID, m.Spec.Revision}, Agent: AgentRef{m.Agent, m.AgentVersion},
		Run: RunRef{"run_sample", "task_sample"}, Config: m.Config, Data: data, Simulation: true}
	res.Request, _ = json.Marshal(req)
	if len(res.Request) > MaxRequest {
		res.Error = "请求超过 256 KiB，请收窄数据范围"
		return res
	}
	if m.Call == nil {
		res.Error = "未配置外呼"
		return res
	}
	timeout := m.Spec.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	body, err := m.Call(cctx, req)
	res.LatencyMS = time.Since(start).Milliseconds()
	res.Response = clip(string(body), MaxResponse)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	dec, need := decisionFor(hook)
	if err := decode(body, dec); err != nil {
		res.Error = err.Error()
		return res
	}
	res.Decision, _ = json.Marshal(dec)
	res.Required = need()
	res.Missing = perms.Missing(res.Required)
	return res
}

// CheckItem is one conformance result (§11).
type CheckItem struct {
	Hook   string `json:"hook"`
	Check  string `json:"check"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// Conformance runs the protocol checks for every declared hook: a valid
// envelope and decision, permissions within perms, the latency budget,
// the same decision for the same delivery, and — for a proposed history
// fold — no new fold on the folded history.
func (m *Middleware) Conformance(ctx context.Context, perms runtime.Permissions) []CheckItem {
	var out []CheckItem
	add := func(hook, check string, ok bool, detail string) {
		out = append(out, CheckItem{Hook: hook, Check: check, OK: ok, Detail: detail})
	}
	timeout := m.Spec.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	for _, hook := range m.Spec.Hooks {
		first := m.Probe(ctx, hook, nil, perms)
		add(hook, "响应合法", first.Error == "", first.Error)
		if first.Error != "" {
			continue
		}
		add(hook, "权限在批准范围内", len(first.Missing) == 0, fmt.Sprint(first.Missing))
		add(hook, "耗时在超时预算内", time.Duration(first.LatencyMS)*time.Millisecond <= timeout, fmt.Sprintf("%d ms / %d ms", first.LatencyMS, timeout.Milliseconds()))
		second := m.Probe(ctx, hook, nil, perms)
		same := second.Error == "" && bytes.Equal(first.Decision, second.Decision)
		add(hook, "同一投递结果一致", same, map[bool]string{true: "", false: "两次决定不同：" + string(first.Decision) + " / " + string(second.Decision) + second.Error}[same])
		if hook == HookBeforeAgent || hook == HookBeforeModel {
			var dec modelDecision
			_ = json.Unmarshal(first.Decision, &dec)
			if dec.FoldHistory != nil {
				c := sampleCall()
				var kept []runtime.HistoryMessage
				for _, h := range c.History() {
					if h.Seq > dec.FoldHistory.Through {
						kept = append(kept, h)
					}
				}
				folded := append([]runtime.HistoryMessage{{Seq: 4, Message: schema.Message{Role: schema.RoleUser,
					Content: []schema.Block{{Type: schema.BlockText, Text: dec.FoldHistory.Summary}}}}}, kept...)
				c.SetHistory(folded)
				again := m.Probe(ctx, hook, m.modelData(c), perms)
				var dec2 modelDecision
				_ = json.Unmarshal(again.Decision, &dec2)
				add(hook, "折叠后不再重复提议", again.Error == "" && dec2.FoldHistory == nil, again.Error)
			}
		}
	}
	return out
}

// ReplayData builds hook's data from a real run, within the scope: for the
// model hooks from its stored messages (the reply is the last assistant
// text for after_model), for the tool hooks from one of its calls.
func (m *Middleware) ReplayData(hook string, def ReplayDefinition, history []runtime.HistoryMessage, call *runtime.ToolCall, result string, isErr bool, status, final string) (map[string]any, error) {
	switch hook {
	case HookBeforeAgent, HookBeforeModel:
		c := &runtime.ModelCall{Turn: 1, Request: &model.Request{}}
		c.Definition.Model = def.Model
		c.Request.System = def.System
		for _, n := range def.Tools {
			c.Request.Tools = append(c.Request.Tools, model.ToolDef{Name: n})
		}
		c.SetHistory(history)
		return m.modelData(c), nil
	case HookAfterModel:
		var reply string
		for i := len(history) - 1; i >= 0 && reply == ""; i-- {
			if history[i].Message.Role == schema.RoleAssistant {
				for _, b := range history[i].Message.Content {
					if b.Type == schema.BlockText {
						reply += b.Text
					}
				}
			}
		}
		text, cut := m.text(reply)
		data := map[string]any{"turn": 1, "reply": text, "tool_calls": []wireBlock{}}
		if cut {
			data["truncated"] = true
		}
		return data, nil
	case HookPrepareToolCall, HookBeforeToolCall, HookAfterToolCall:
		if call == nil {
			return nil, fmt.Errorf("这次运行没有可用于 %s 的工具调用", hook)
		}
		data := m.toolData(call)
		if hook == HookAfterToolCall {
			data["is_error"] = isErr
			if m.Spec.Scope.ToolResult {
				t, c := m.text(result)
				data["result"] = t
				if c {
					data["truncated"] = true
				}
			}
		}
		return data, nil
	case HookAfterAgent:
		data := map[string]any{"status": status}
		if m.Spec.Scope.RunResult {
			t, _ := m.text(final)
			data["result"] = t
		}
		return data, nil
	}
	return nil, fmt.Errorf("钩子 %q 不支持", hook)
}

// ReplayDefinition is the part of a run's definition a replay sends.
type ReplayDefinition struct {
	Model  string
	System string
	Tools  []string
}
