package remote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Agentkit returns m as agentkit middleware (design 23: agentkit
// middleware replaces runtime middleware). The wire protocol is the same
// (middleware/v1): before_agent / before_model edit the request (system,
// tools) or finish the run, after_model accepts, sends back or rewrites
// the reply, before_tool_call allows / asks / denies, prepare_tool_call
// rewrites the input, after_tool_call rewrites the result, after_agent
// notifies. Responses of model hooks are recorded per delivery in the
// thread (channel "remote_<id>") and reused. route_model and
// fold_history need the engine and are noted and ignored here.
func (m *Middleware) Agentkit() agentkit.Middleware {
	return &akRemote{m: m, ch: kernel.NewReducedChannel("remote_"+m.Spec.ID, kernel.Append[runtime.StateWrite])}
}

type akRemote struct {
	m  *Middleware
	ch kernel.Channel[[]runtime.StateWrite]
}

func (a *akRemote) Name() string                  { return a.m.Spec.ID }
func (a *akRemote) Hooks() []string               { return a.hooks() }
func (a *akRemote) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{a.ch} }
func (a *akRemote) MarshalJSON() ([]byte, error)  { return json.Marshal(a.m.Spec) }
func (a *akRemote) Inner() *Middleware            { return a.m }

func (a *akRemote) Placement() agentkit.Placement {
	p := a.m.Spec.Place
	return agentkit.Placement{Phase: agentkit.Phase(p.Phase), After: p.After, Before: p.Before}
}

func (a *akRemote) FailMode() agentkit.FailMode {
	switch a.m.Spec.Fail {
	case runtime.FailOpen:
		return agentkit.FailOpen
	case runtime.FailClosed:
		return agentkit.FailClosed
	}
	return agentkit.FailDefault
}

// hooks maps the protocol hooks onto agentkit's.
func (a *akRemote) hooks() []string {
	var out []string
	add := func(h string) {
		if !slices.Contains(out, h) {
			out = append(out, h)
		}
	}
	for _, h := range a.m.Spec.Hooks {
		switch h {
		case HookBeforeAgent, HookBeforeModel, HookAfterModel:
			add("wrap_model_call")
		case HookBeforeToolCall, HookPrepareToolCall, HookAfterToolCall:
			add("wrap_tool_call")
		case HookAfterAgent:
			add("after_agent")
		}
	}
	return out
}

func runRef(rt *agentkit.Runtime) RunRef {
	if rt == nil {
		return RunRef{}
	}
	return RunRef{RunID: rt.Thread, TaskID: rt.Thread}
}

func note(ctx context.Context, id, text string) {
	agentkit.EmitNote(ctx, agentkit.Note{Middleware: id, Hook: "remote", Note: text})
}

// turn is the model call number in the current run (1 = first).
func turn(msgs []schema.Message) int {
	start := 0
	for i := len(msgs) - 1; i >= 0; i-- {
		if userText(msgs[i]) {
			start = i
			break
		}
	}
	n := 1
	for _, m := range msgs[start:] {
		if m.Role == schema.RoleAssistant {
			n++
		}
	}
	return n
}

func historyOf(msgs []schema.Message) []runtime.HistoryMessage {
	out := make([]runtime.HistoryMessage, len(msgs))
	for i, m := range msgs {
		out[i] = runtime.HistoryMessage{Seq: int64(i + 1), Message: m}
	}
	return out
}

// modelDataOf is modelData for an agentkit request.
func (a *akRemote) modelDataOf(r *agentkit.ModelRequest, t int) map[string]any {
	m := a.m
	modelName := ""
	if r.Model != nil {
		modelName = r.Model.Info().Model
	}
	data := map[string]any{"turn": t, "model": modelName}
	var omitted []string
	cut := false
	if msgs, cm := m.messagesData(historyOf(r.Messages)); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
		data["messages"], cut = msgs, cm
	} else {
		omitted = append(omitted, "messages")
	}
	if m.Spec.Scope.System {
		s, cs := m.text(r.System)
		data["system"], cut = s, cut || cs
	} else {
		omitted = append(omitted, "system")
	}
	switch m.Spec.Scope.Tools {
	case "names", "specs":
		var names []string
		var specs []map[string]any
		for _, tl := range r.Tools {
			sp := tl.Spec()
			names = append(names, sp.Name)
			specs = append(specs, map[string]any{"Name": sp.Name, "Description": sp.Description, "InputSchema": sp.InputSchema})
		}
		if m.Spec.Scope.Tools == "names" {
			data["tools"] = names
		} else {
			data["tools"] = specs
		}
	default:
		omitted = append(omitted, "tools")
	}
	if len(omitted) > 0 {
		data["omitted"] = omitted
	}
	if cut {
		data["truncated"] = true
	}
	return data
}

func (a *akRemote) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	m := a.m
	t := turn(r.Messages)
	st := runtime.NewState(a.ch.Get(r.State)...)
	cp := *r
	var finish *string
	for _, hook := range []string{HookBeforeAgent, HookBeforeModel} {
		if !m.hooked(hook) || (hook == HookBeforeAgent && t != 1) || (hook == HookBeforeModel && !m.Spec.Frequency.Due(t)) {
			continue
		}
		var dec modelDecision
		n, took, err := m.exchange(ctx, hook, runRef(r.Runtime), fmt.Sprint(t), a.modelDataOf(&cp, t), &dec, st)
		if err != nil {
			return nil, err
		}
		note(ctx, m.Spec.ID, callNote(took, n))
		if len([]rune(dec.AppendSystem)) > maxAppendSystem {
			return nil, fmt.Errorf("append_system 超过 %d 字", maxAppendSystem)
		}
		if dec.AppendSystem != "" {
			block := "<!-- 外部中间件 " + m.Spec.ID + " -->\n" + dec.AppendSystem
			cp.System = strings.TrimSpace(cp.System + "\n\n" + block)
		}
		if len(dec.RemoveTools) > 0 {
			var kept []tool.Tool
			for _, tl := range cp.Tools {
				if !slices.Contains(dec.RemoveTools, tl.Spec().Name) {
					kept = append(kept, tl)
				}
			}
			cp.Tools = kept
			if len(kept) == 0 {
				cp.ToolChoice = "none"
			}
		}
		if dec.RouteModel != "" {
			note(ctx, m.Spec.ID, "route_model ignored: the agent has no model resolver")
		}
		if dec.FoldHistory != nil {
			note(ctx, m.Spec.ID, "fold_history ignored: history edits need the engine")
		}
		if dec.Finish != nil {
			finish = dec.Finish
		}
	}
	writes := func() []kernel.Write {
		if ws := st.PendingWrites(); len(ws) > 0 {
			return []kernel.Write{a.ch.Set(ws)}
		}
		return nil
	}
	if finish != nil {
		msg := schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: *finish}}}
		return &agentkit.ModelResponse{Message: &msg, Writes: writes(), Jump: agentkit.JumpEnd}, nil
	}
	for retries := 0; ; retries++ {
		resp, err := next(ctx, &cp)
		if err != nil || resp == nil || resp.Message == nil || !m.hooked(HookAfterModel) || !m.Spec.Frequency.Due(t) {
			return withWrites(resp, writes()), err
		}
		reply, feedback, err := a.afterModel(ctx, r, t, *resp.Message)
		if err != nil {
			return nil, err
		}
		if feedback == "" || retries >= 2 || hasToolUse(*resp.Message) {
			out := *resp
			out.Message = &reply
			return withWrites(&out, writes()), nil
		}
		cp.Messages = append(slices.Clone(cp.Messages), *resp.Message, schema.Message{Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: "[threads3] Your previous reply was rejected: " + feedback + " Write the reply again."}}})
	}
}

func withWrites(resp *agentkit.ModelResponse, ws []kernel.Write) *agentkit.ModelResponse {
	if resp == nil || len(ws) == 0 {
		return resp
	}
	out := *resp
	out.Writes = append(slices.Clone(resp.Writes), ws...)
	return &out
}

func hasToolUse(m schema.Message) bool {
	return slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse })
}

// afterModel asks the service about a reply: the (possibly rewritten)
// reply and feedback when it sends the reply back.
func (a *akRemote) afterModel(ctx context.Context, r *agentkit.ModelRequest, t int, msg schema.Message) (schema.Message, string, error) {
	m := a.m
	var text strings.Builder
	var calls []wireBlock
	for _, b := range msg.Content {
		switch b.Type {
		case schema.BlockText:
			text.WriteString(b.Text)
		case schema.BlockToolUse:
			wb := wireBlock{Type: "tool_call", Tool: b.ToolName}
			if m.Spec.Scope.ToolInput {
				wb.Input = b.Input
			}
			calls = append(calls, wb)
		}
	}
	reply, cut := m.text(text.String())
	data := map[string]any{"turn": t, "reply": reply, "tool_calls": calls}
	if msgs, cm := m.messagesData(historyOf(r.Messages)); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
		data["messages"], cut = msgs, cut || cm
	}
	if cut {
		data["truncated"] = true
	}
	var dec replyDecision
	n, took, err := m.exchange(ctx, HookAfterModel, runRef(r.Runtime), fmt.Sprint(t), data, &dec, nil)
	if err != nil {
		return msg, "", err
	}
	note(ctx, m.Spec.ID, callNote(took, n))
	feedback := ""
	switch dec.Verdict {
	case "", "accept":
	case "retry":
		if feedback = strings.TrimSpace(dec.Feedback); feedback == "" {
			return msg, "", errors.New("retry 缺少 feedback")
		}
		feedback = clip(feedback, 2000)
	default:
		return msg, "", fmt.Errorf("verdict %q 不合法（accept / retry）", dec.Verdict)
	}
	if dec.ReplaceText != nil {
		out := make([]schema.Block, 0, len(msg.Content))
		replaced := false
		for _, b := range msg.Content {
			if b.Type == schema.BlockText {
				if !replaced {
					out = append(out, schema.Block{Type: schema.BlockText, Text: clip(*dec.ReplaceText, 64<<10)})
					replaced = true
				}
				continue
			}
			out = append(out, b)
		}
		if !replaced {
			out = append([]schema.Block{{Type: schema.BlockText, Text: clip(*dec.ReplaceText, 64<<10)}}, out...)
		}
		msg.Content = out
	}
	return msg, feedback, nil
}

func (a *akRemote) toolCall(c *agentkit.ToolCall) *runtime.ToolCall {
	spec := tool.Spec{Name: c.Name}
	if c.Tool != nil {
		spec = c.Tool.Spec()
	}
	ref := runRef(c.Runtime)
	return &runtime.ToolCall{RunID: ref.RunID, TaskID: ref.TaskID, CallID: c.ID, Spec: spec, Input: c.Input}
}

func (a *akRemote) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	m := a.m
	call := c
	if m.hooked(HookPrepareToolCall) {
		in, err := m.PrepareToolCall(ctx, a.toolCall(c))
		if err != nil {
			return tool.Result{}, err
		}
		if len(in) > 0 {
			cp := *c
			cp.Input = in
			call = &cp
		}
	}
	if m.hooked(HookBeforeToolCall) {
		pre := m.BeforeToolCall(ctx, a.toolCall(call))
		switch pre.Decision {
		case hooks.DecDeny:
			agentkit.DenyTool(ctx)
			return tool.TextResult("tool call blocked by hook: "+pre.Reason, true), nil
		case hooks.DecAsk:
			d, err := kernel.InterruptAs[agentkit.Decision](ctx, agentkit.ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: call.Input,
				Description: "hook: " + pre.Reason, Allowed: []agentkit.DecisionType{agentkit.Approve, agentkit.Reject}})
			if err != nil {
				return tool.Result{}, err
			}
			if d.Type != agentkit.Approve {
				agentkit.DenyTool(ctx)
				return tool.TextResult("tool call denied by the user. "+d.Message, true), nil
			}
		}
	}
	res, err := next(ctx, call)
	if err != nil || !m.hooked(HookAfterToolCall) {
		return res, err
	}
	var text strings.Builder
	for _, b := range res.Content {
		text.WriteString(b.Text)
	}
	post := m.AfterToolCall(ctx, a.toolCall(call), text.String(), res.IsError)
	switch {
	case post.Text != nil:
		res = tool.TextResult(*post.Text, res.IsError || post.IsError)
	case post.Append != "":
		res.Content = append(slices.Clone(res.Content), schema.Block{Type: schema.BlockText, Text: post.Append})
		res.IsError = res.IsError || post.IsError
	default:
		res.IsError = res.IsError || post.IsError
	}
	return res, nil
}

func (a *akRemote) AfterAgent(ctx context.Context, c *agentkit.Context) error {
	msgs := c.Messages()
	result := ""
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleAssistant {
			for _, b := range msgs[i].Content {
				if b.Type == schema.BlockText {
					result += b.Text
				}
			}
			break
		}
	}
	ref := runRef(c.Runtime)
	return a.m.AfterAgent(ctx, runtime.AgentResult{RunID: ref.RunID, TaskID: ref.TaskID, Status: "succeeded", Result: result})
}

var (
	_ agentkit.WrapModelCallHook = (*akRemote)(nil)
	_ agentkit.WrapToolCallHook  = (*akRemote)(nil)
	_ agentkit.AfterAgentHook    = (*akRemote)(nil)
	_ agentkit.HookLister        = (*akRemote)(nil)
)
