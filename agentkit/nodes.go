package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// runtime marks ctx as this agent's and returns its Runtime.
func (a *Agent) runtime(ctx context.Context) (context.Context, *Runtime) {
	ctx = context.WithValue(ctx, agentKey{}, a.cfg.name)
	rt := RuntimeOf(ctx)
	if rt == nil {
		rt = &Runtime{Agent: a.cfg.name}
	}
	rt.Models = a.cfg.models
	if a.cfg.observer != nil {
		ctx = context.WithValue(ctx, observerKey{}, a.cfg.observer)
	}
	return ctx, rt
}

func (a *Agent) hookNode(fn func(context.Context, *Context) error) kernel.Node {
	return func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
		ctx, rt := a.runtime(ctx)
		c := &Context{State: s, Thread: rt.Thread, Runtime: rt}
		if err := fn(ctx, c); err != nil {
			return nil, err
		}
		if added, replaced := appended(c.writes); len(added) > 0 || replaced || len(c.writes) > 0 {
			a.project(ctx, Commit{Thread: rt.Thread, Node: "hooks", Messages: added, Replaced: replaced, Steered: written[string](c.writes, steerApplied.Name()), Writes: c.writes})
		}
		cmd := kernel.Update(c.writes...)
		return cmd, a.jump(cmd, c.jump, s.With(c.writes...))
	}
}

// written decodes the values a channel received in ws (append channels).
func written[T any](ws []kernel.Write, channel string) []T {
	var out []T
	for _, w := range ws {
		var vs []T
		if w.Channel == channel && json.Unmarshal(w.Value, &vs) == nil {
			out = append(out, vs...)
		}
	}
	return out
}

// appended lists the messages a hook's writes add; replaced reports a
// rewrite of the history (RemoveAll), whose result is then added.
func appended(ws []kernel.Write) (added []schema.Message, replaced bool) {
	for _, w := range ws {
		if w.Channel != Messages.Name() {
			continue
		}
		var msgs []schema.Message
		if json.Unmarshal(w.Value, &msgs) != nil {
			continue
		}
		for _, m := range msgs {
			if m.ID == RemoveAll {
				replaced, added = true, nil
				continue
			}
			added = append(added, m)
		}
	}
	return added, replaced
}

// jump sets cmd's routing for j on state s ("" = the node's edges).
func (a *Agent) jump(cmd *kernel.Command, j Jump, s kernel.State) error {
	switch j {
	case "":
	case JumpEnd:
		cmd.Goto = []string{a.exit}
	case JumpModel:
		cmd.Goto = []string{a.loopEntry}
	case JumpTools:
		cmd.Send = a.toolSends(s)
		if len(cmd.Send) == 0 {
			cmd.Goto = []string{a.loopEntry}
		}
	default:
		return fmt.Errorf("agentkit: unknown jump %q", j)
	}
	return nil
}

func (a *Agent) systemPrompt(ctx context.Context, s kernel.State, rt *Runtime) string {
	parts := []string{a.cfg.system}
	for _, p := range a.prompts {
		parts = append(parts, p(ctx, s, rt))
	}
	if a.cfg.output != nil {
		parts = append(parts, a.outputInstruction(a.native(a.model, a.tools)))
	}
	var out []string
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, "\n\n")
}

func (a *Agent) modelNode(ctx context.Context, s kernel.State) (*kernel.Command, error) {
	ctx, rt := a.runtime(ctx)
	// the request shares the state's list, clipped to its length so an
	// append copies instead of writing into the capacity the next fold may
	// claim (growAppend); wrappers never assign into it or edit a message's
	// content in place (they copy first — the mwtest contract), so a long
	// thread is not copied per call
	req := &ModelRequest{Model: a.model, System: a.systemPrompt(ctx, s, rt), Messages: slices.Clip(Messages.Shared(s)), Tools: a.tools,
		Settings: a.cfg.settings, State: s, Runtime: rt}
	a.prepareOutput(req)
	// one flag per model step: set when an attempt failed after streaming
	// part of its output, so retry / fallback wrappers do not send a
	// second answer after it (a finished reply a wrapper rejects, e.g. a
	// refusal, may still fall back)
	ctx = context.WithValue(ctx, streamedKey{}, new(atomic.Bool))
	handler := a.callModel
	for _, w := range reversed(a.wrapModel) {
		next := handler
		handler = func(ctx context.Context, r *ModelRequest) (*ModelResponse, error) {
			return w.WrapModelCall(ctx, r, next)
		}
	}
	resp, err := handler(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp == nil || resp.Message == nil {
		return nil, errors.New("agentkit: model call returned no message")
	}
	msg := normalizeReply(*resp.Message)
	// messages a wrapper added for the reply's context (steered input) are
	// projected before the reply
	before, replaced := appended(resp.Writes)
	// a reply is a new message: a provider reusing an id (fixed-id
	// gateways, proxies) must not make it replace a stored one (Messages
	// replaces by id) — the earlier reply and its tool calls would vanish
	taken := func(m schema.Message) bool { return m.ID == msg.ID }
	if slices.ContainsFunc(Messages.Shared(s), taken) || slices.ContainsFunc(before, taken) {
		msg.ID = id.New("msg")
	}
	if err := a.logReply(ctx, rt.Thread, append(slices.Clone(before), msg)); err != nil {
		return nil, err
	}
	// a wrapper's writes describe the context the reply was produced from
	// (e.g. a history fold), so they apply before the reply is appended
	ws := append(slices.Clone(resp.Writes), Messages.Set([]schema.Message{msg}))
	a.project(ctx, Commit{Thread: rt.Thread, Node: "model", Messages: append(before, msg), Writes: ws, Replaced: replaced,
		Steered: written[string](resp.Writes, steerApplied.Name())})
	cmd := kernel.Update(ws...)
	return cmd, a.jump(cmd, resp.Jump, s.With(ws...))
}

type streamedKey struct{}

// streamed reports whether a call of the model step ctx belongs to failed
// after streaming part of its output (text or thinking deltas): the
// consumer has seen half an answer, trying again would show it a second.
func streamed(ctx context.Context) bool {
	f, ok := ctx.Value(streamedKey{}).(*atomic.Bool)
	return ok && f.Load()
}

func normalizeReply(m schema.Message) schema.Message {
	if m.ID == "" {
		m.ID = id.New("msg")
	}
	m.Role = schema.RoleAssistant
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	seen := map[string]bool{}
	m.Content = append([]schema.Block(nil), m.Content...)
	for i, b := range m.Content {
		if b.Type != schema.BlockToolUse {
			continue
		}
		if b.ToolCallID == "" || seen[b.ToolCallID] {
			m.Content[i].ToolCallID = id.New("call")
		}
		if len(b.Input) == 0 {
			m.Content[i].Input = json.RawMessage(`{}`)
		}
		seen[m.Content[i].ToolCallID] = true
	}
	return m
}

// delta is the custom stream payload of model deltas and forwarded
// sub-agent events (Agent marks it; Path is the sub-agent chain).
type delta struct {
	Agent   string          `json:"agent_delta"`
	Path    []string        `json:"path,omitempty"`
	Tasks   []string        `json:"tasks,omitempty"`
	Kind    string          `json:"kind"`
	Text    string          `json:"text,omitempty"`
	Message *schema.Message `json:"message,omitempty"`
	Tool    *ToolEvent      `json:"tool,omitempty"`
	// tool_call_delta only
	Index      int    `json:"index,omitempty"`
	ToolCallID string `json:"tool_call_id,omitempty"`
	ToolName   string `json:"tool_name,omitempty"`
}

const (
	kindMessage       = "message"
	kindToolStart     = "tool_start"
	kindToolResult    = "tool_result"
	kindSubagentStart = "subagent_start"
	kindSubagentEnd   = "subagent_end"
)

func (a *Agent) callModel(ctx context.Context, r *ModelRequest) (*ModelResponse, error) {
	st := r.Settings
	req := &model.Request{System: r.System, Messages: closeDangling(r.Messages), ToolChoice: r.ToolChoice, ResponseFormat: r.ResponseFormat,
		MaxOutputTokens: st.MaxOutputTokens, Temperature: st.Temperature, TopP: st.TopP, Stop: st.Stop, Thinking: st.Thinking, Options: st.Options}
	for _, t := range r.Tools {
		sp := t.Spec()
		req.Tools = append(req.Tools, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: sp.InputSchema})
	}
	a.restoreOutputTool(r, req)
	if err := a.logRequest(ctx, r, req); err != nil {
		return nil, err
	}
	if a.cfg.modelLog != nil {
		capture := &model.Capture{}
		ctx = model.WithCapture(ctx, capture)
		start := time.Now()
		var resp *ModelResponse
		var err error
		defer func() {
			var msg *schema.Message
			if resp != nil {
				msg = resp.Message
			}
			a.logModelCall(ctx, r.Model, req, start, msg, err, capture)
		}()
		resp, err = a.streamModel(ctx, r, req)
		return resp, err
	}
	return a.streamModel(ctx, r, req)
}

func (a *Agent) streamModel(ctx context.Context, r *ModelRequest, req *model.Request) (*ModelResponse, error) {
	stream, err := r.Model.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	partial := false
	msg, err := model.Collect(stream, func(ev model.StreamEvent) {
		switch ev.Type {
		case model.EventTextDelta, model.EventThinkingDelta:
			partial = true
			kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: ev.Type, Text: ev.Delta})
		case model.EventToolCallDelta:
			// provisional: the finished message's tool_use block is authoritative
			kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: ev.Type, Text: ev.Delta, Index: ev.Index, ToolCallID: ev.ToolCallID, ToolName: ev.ToolName})
		}
	})
	if err != nil {
		if f, ok := ctx.Value(streamedKey{}).(*atomic.Bool); ok && partial {
			f.Store(true)
		}
		return nil, err
	}
	return &ModelResponse{Message: msg}, nil
}

func (a *Agent) toolNode(ctx context.Context, s kernel.State) (*kernel.Command, error) {
	ctx, rt := a.runtime(ctx)
	u := toolCallArg.Get(s)
	call := &ToolCall{ID: u.ID, Name: u.Name, Input: u.Input, Tool: a.byName[u.Name], State: s, Runtime: rt}
	tc := &toolCtx{state: s, callID: u.ID}
	ctx = context.WithValue(ctx, toolCtxKey{}, tc)
	handler := a.toolHandler()
	tc.nested = func(ctx context.Context, name string, input json.RawMessage) (tool.Result, error) {
		tc.mu.Lock()
		tc.calls++
		nid := fmt.Sprintf("%s-j%d", u.ID, tc.calls)
		tc.mu.Unlock()
		var raw json.RawMessage
		var err error
		raw, err = kernel.Journal(ctx, "call:"+nid, func() (json.RawMessage, error) {
			res, err := handler(ctx, &ToolCall{ID: nid, Name: name, Input: input, Tool: a.byName[name], State: s, Runtime: rt})
			if err != nil {
				return nil, err
			}
			return json.Marshal(res)
		})
		if err != nil {
			return tool.Result{}, err
		}
		var res tool.Result
		err = json.Unmarshal(raw, &res)
		return res, err
	}
	start := time.Now()
	kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: kindToolStart, Tool: &ToolEvent{ID: u.ID, Name: u.Name, Input: u.Input}})
	res, err := handler(ctx, call)
	if err != nil {
		var ie infraErr
		if errors.As(err, &ie) {
			return nil, ie.err // checkpointer / durability failure: abort step so recovery retries
		}
		if kernel.IsInterrupt(err) || ctx.Err() != nil || errors.Is(err, kernel.ErrLeaseLost) {
			return nil, err // a pause, lost lease, or cancelled run: the call is not finished
		}
		res = tool.TextResult("error: "+err.Error(), true)
	}
	kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: kindToolResult, Tool: &ToolEvent{
		ID: u.ID, Name: u.Name, Input: u.Input, Output: toolResultText(res), IsError: res.IsError, Duration: time.Since(start),
	}})
	msg := schema.Message{ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: time.Now().UTC(), Content: []schema.Block{{
		Type: schema.BlockToolResult, ToolCallID: u.ID, ToolName: u.Name, IsError: res.IsError, Content: res.Content}}}
	cmd := kernel.Update(append([]kernel.Write{Messages.Set([]schema.Message{msg})}, tc.writes...)...)
	a.project(ctx, Commit{Thread: rt.Thread, Node: "tools", Messages: []schema.Message{msg}, Call: &u, Result: &res, Writes: tc.writes, Denied: tc.denied})
	if tc.end {
		cmd.Goto = []string{a.exit}
	}
	return cmd, nil
}

// toolHandler is execTool wrapped in the wrap_tool_call chain.
func (a *Agent) toolHandler() ToolHandler {
	handler := a.execTool
	for _, w := range reversed(a.wrapTool) {
		next := handler
		handler = func(ctx context.Context, c *ToolCall) (tool.Result, error) { return w.WrapToolCall(ctx, c, next) }
	}
	return handler
}

type durableToolOutcome struct {
	Result tool.Result    `json:"result"`
	Writes []kernel.Write `json:"writes,omitempty"`
}

func (a *Agent) execTool(ctx context.Context, c *ToolCall) (tool.Result, error) {
	if c.Tool == nil {
		return tool.TextResult(fmt.Sprintf("unknown tool %q", c.Name), true), nil
	}
	spec := c.Tool.Spec()
	if err := tool.Validate(spec, c.Input); err != nil {
		return tool.TextResult("invalid arguments: "+err.Error(), true), nil
	}
	info, _ := kernel.Info(ctx)
	call := tool.Call{RunID: info.ThreadID, TaskID: info.ThreadID, Agent: a.cfg.name, CallID: c.ID, AttemptID: fmt.Sprintf("%s#%d", c.ID, info.Attempt),
		IdempotencyKey: info.ThreadID + "/" + c.ID, Input: c.Input, Workdir: a.cfg.workdir, Sandbox: a.cfg.sandbox,
		Emit: func(typ string, data any) {
			kernel.Emit(ctx, map[string]any{"tool_event": typ, "call_id": c.ID, "data": data})
		},
		Custom: func(name string, v any) {
			kernel.Emit(ctx, map[string]any{"tool_event": name, "call_id": c.ID, "data": v})
		}}
	toolBaseCtx := ctx
	run := func(context.Context) (tool.Result, error) {
		ctx := toolBaseCtx
		if spec.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, spec.Timeout)
			defer cancel()
		}
		return c.Tool.Execute(tool.WithCall(ctx, call), call)
	}
	if dc, ok := durableCompatCtx(ctx); ok {
		tc, _ := ctx.Value(toolCtxKey{}).(*toolCtx)
		base := 0
		if tc != nil {
			base = len(tc.writes)
		}
		tracked := func(ctx context.Context) (durableToolOutcome, error) {
			res, err := run(ctx)
			var writes []kernel.Write
			if tc != nil {
				writes = append([]kernel.Write(nil), tc.writes[base:]...)
				tc.writes = tc.writes[:base]
			}
			return durableToolOutcome{Result: res, Writes: writes}, err
		}
		var out durableToolOutcome
		var err error
		if guarded(spec) && !a.cfg.noEffectGuard {
			out, err = durable.Effect(dc, "execute", ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input, Kind: KindOutcomeUnknown}, tracked)
		} else {
			out, err = durable.Step(dc, "execute", tracked)
		}
		if tc != nil {
			tc.writes = append(tc.writes, out.Writes...)
		}
		if err != nil && durable.IsSystemError(err) {
			return tool.Result{}, infraErr{err}
		}
		return out.Result, err
	}
	if guarded(spec) && !a.cfg.noEffectGuard {
		rc, err := kernel.BeginEffect(ctx, ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input, Kind: KindOutcomeUnknown})
		if err != nil {
			if kernel.IsInterrupt(err) {
				return tool.Result{}, err
			}
			return tool.Result{}, infraErr{err}
		}
		if rc.Applied {
			return tool.TextResult(strings.TrimSpace("This call was interrupted, and an operator confirmed it took effect. "+rc.Note), false), nil
		}
	}
	return run(ctx)
}

type infraErr struct{ err error }

func (e infraErr) Error() string { return e.err.Error() }
func (e infraErr) Unwrap() error { return e.err }

// guarded tools must not run twice after a crash: exec and external
// writes that are not declared idempotent (workspace writes re-run).
func guarded(s tool.Spec) bool {
	return !s.Idempotent && (s.Effect == tool.EffectExec || s.Effect == tool.EffectExternalWrite)
}
