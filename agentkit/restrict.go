package agentkit

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Permission is a power a restricted middleware needs beyond editing the
// model request and its own state channels.
type Permission string

// Permissions is a grant (nil = unrestricted).
type Permissions []Permission

// Has reports whether p is granted.
func (ps Permissions) Has(p Permission) bool { return ps == nil || slices.Contains(ps, p) }

// Missing returns the permissions of need not in the set, sorted.
func (ps Permissions) Missing(need []Permission) []Permission {
	var out []Permission
	for _, p := range need {
		if !ps.Has(p) && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

const (
	// PermFinish: end the loop (JumpEnd, or a wrap_model_call answering
	// without calling the model).
	PermFinish Permission = "finish_run"
	// PermCallTools: run tool calls the model did not propose (JumpTools,
	// a planned reply with tool_use).
	PermCallTools Permission = "call_tools"
	// PermRejectReply: send the model's reply back (after_model JumpModel,
	// calling the model again from wrap_model_call).
	PermRejectReply Permission = "reject_reply"
	// PermEditReply: change the text of the model's reply.
	PermEditReply Permission = "edit_reply"
	// PermHistoryEdit: change the stored conversation (append, replace or
	// remove messages other than the reply).
	PermHistoryEdit Permission = "history_edit"
	// PermRouteModel: send the call to another model.
	PermRouteModel Permission = "route_model"
	// PermPrepareToolInput: change a tool call's input.
	PermPrepareToolInput Permission = "prepare_tool_input"
	// PermGrantTools: offer tools the agent does not have.
	PermGrantTools Permission = "grant_tools"
	// PermAnswerTool: answer a tool call without running the tool.
	PermAnswerTool Permission = "answer_tool"
	// PermNetwork is declared by middleware that calls out; hosts check it
	// before granting, agentkit does not enforce it.
	PermNetwork Permission = "network"
)

// Note is a middleware decision or refusal, streamed as the custom event
// {"middleware_note": Note}.
type Note struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"`
	Note       string `json:"note"`
	// Denied names the permission a refused effect needed.
	Denied Permission `json:"denied,omitempty"`
}

// EmitNote streams a middleware note.
func EmitNote(ctx context.Context, n Note) { Emit(ctx, map[string]Note{"middleware_note": n}) }

// RestrictOption tunes Restrict.
type RestrictOption func(*restricted)

// RefusalsFail makes a refused effect fail the call (the run errors, a
// tool call gets an error result) instead of being undone with a note.
func RefusalsFail() RestrictOption { return func(r *restricted) { r.closed = true } }

// Restrict runs mw with only perms (hosts governing third-party or tenant
// middleware; trusted code needs no restriction). Without a permission an
// effect is undone and noted (or fails, RefusalsFail): request edits other
// than routing and granting tools are free, and so are writes to mw's own
// channels; everything else maps to a Permission. Restricting an already
// restricted middleware intersects the permission sets.
func Restrict(perms []Permission, mw Middleware, opts ...RestrictOption) Middleware {
	if inner, ok := mw.(*restricted); ok {
		var both []Permission
		for _, p := range perms {
			if slices.Contains(inner.perms, p) {
				both = append(both, p)
			}
		}
		perms, mw = both, inner.mw
		opts = append([]RestrictOption{func(r *restricted) { r.closed = inner.closed }}, opts...)
	}
	r := &restricted{mw: mw, perms: slices.Clone(perms), own: map[string]bool{}}
	for _, o := range opts {
		o(r)
	}
	if cp, ok := mw.(ChannelProvider); ok {
		for _, ch := range cp.Channels() {
			r.own[ch.Name()] = true
		}
	}
	return r
}

type restricted struct {
	mw     Middleware
	perms  []Permission
	closed bool
	own    map[string]bool
}

// Unwrap returns the restricted middleware.
func (r *restricted) Unwrap() Middleware { return r.mw }

// Permissions lists what r may do.
func (r *restricted) Permissions() []Permission { return slices.Clone(r.perms) }

func (r *restricted) Name() string { return r.mw.Name() }

func (r *restricted) Hooks() []string {
	var out []string
	for _, h := range []struct {
		name string
		ok   bool
	}{{hookBeforeAgent, takes[BeforeAgentHook](r.mw, hookBeforeAgent)}, {hookBeforeModel, takes[BeforeModelHook](r.mw, hookBeforeModel)},
		{hookAfterModel, takes[AfterModelHook](r.mw, hookAfterModel)}, {hookAfterAgent, takes[AfterAgentHook](r.mw, hookAfterAgent)},
		{hookWrapModel, takes[WrapModelCallHook](r.mw, hookWrapModel)}, {hookWrapTool, takes[WrapToolCallHook](r.mw, hookWrapTool)}} {
		if h.ok {
			out = append(out, h.name)
		}
	}
	return out
}

func (r *restricted) Tools() []tool.Tool {
	if tp, ok := r.mw.(ToolProvider); ok {
		return tp.Tools()
	}
	return nil
}

func (r *restricted) SystemPrompt(s kernel.State) string {
	if pp, ok := r.mw.(PromptProvider); ok {
		return pp.SystemPrompt(s)
	}
	return ""
}

func (r *restricted) Channels() []kernel.ChannelDef {
	if cp, ok := r.mw.(ChannelProvider); ok {
		return cp.Channels()
	}
	return nil
}

func (r *restricted) has(p Permission) bool { return slices.Contains(r.perms, p) }

// deny records a refused effect; closed mode returns the error to fail.
func (r *restricted) deny(ctx context.Context, hook string, p Permission, what string) error {
	EmitNote(ctx, Note{Middleware: r.mw.Name(), Hook: hook, Note: "permission denied: " + string(p) + " (" + what + ")", Denied: p})
	if r.closed {
		return fmt.Errorf("agentkit: middleware %s: %s needs permission %s", r.mw.Name(), what, p)
	}
	return nil
}

func (r *restricted) BeforeAgent(ctx context.Context, c *Context) error {
	return r.node(ctx, c, hookBeforeAgent, r.mw.(BeforeAgentHook).BeforeAgent)
}
func (r *restricted) BeforeModel(ctx context.Context, c *Context) error {
	return r.node(ctx, c, hookBeforeModel, r.mw.(BeforeModelHook).BeforeModel)
}
func (r *restricted) AfterModel(ctx context.Context, c *Context) error {
	return r.node(ctx, c, hookAfterModel, r.mw.(AfterModelHook).AfterModel)
}
func (r *restricted) AfterAgent(ctx context.Context, c *Context) error {
	return r.node(ctx, c, hookAfterAgent, r.mw.(AfterAgentHook).AfterAgent)
}

// node runs a node-style hook and keeps only the writes and jump perms
// allow.
func (r *restricted) node(ctx context.Context, c *Context, hook string, fn func(context.Context, *Context) error) error {
	if err := fn(ctx, c); err != nil {
		return err
	}
	msgs := c.Messages()
	var reply *schema.Message // after_model: the reply the hook may edit
	if hook == hookAfterModel && len(msgs) > 0 && msgs[len(msgs)-1].Role == schema.RoleAssistant {
		reply = &msgs[len(msgs)-1]
	}
	finishing := c.jump == JumpEnd
	var kept []kernel.Write
	for _, w := range c.writes {
		if r.own[w.Channel] {
			kept = append(kept, w)
			continue
		}
		if w.Channel != Messages.Name() {
			if err := r.deny(ctx, hook, PermHistoryEdit, "write to channel "+w.Channel); err != nil {
				return err
			}
			continue
		}
		var upd []schema.Message
		if json.Unmarshal(w.Value, &upd) != nil {
			continue
		}
		var ok []schema.Message
		for _, m := range upd {
			p, what := r.messagePerm(m, msgs, reply, finishing)
			if p != "" && !r.has(p) {
				if err := r.deny(ctx, hook, p, what); err != nil {
					return err
				}
				continue
			}
			ok = append(ok, m)
		}
		if len(ok) > 0 {
			kept = append(kept, Messages.Set(ok))
		}
	}
	c.writes = kept
	var need Permission
	switch {
	case c.jump == JumpEnd:
		need = PermFinish
	case c.jump == JumpTools:
		need = PermCallTools
	case c.jump == JumpModel && hook == hookAfterModel:
		need = PermRejectReply
	}
	if need != "" && !r.has(need) {
		if err := r.deny(ctx, hook, need, "jump to "+string(c.jump)); err != nil {
			return err
		}
		c.jump = ""
	}
	return nil
}

// messagePerm is the permission a messages write of m needs ("" = none).
func (r *restricted) messagePerm(m schema.Message, msgs []schema.Message, reply *schema.Message, finishing bool) (Permission, string) {
	if m.ID == RemoveAll {
		return PermHistoryEdit, "remove the conversation"
	}
	if reply != nil && m.ID == reply.ID {
		if !sameToolInputs(*reply, m) {
			return PermPrepareToolInput, "change tool call input"
		}
		if TextOf(*reply) != TextOf(m) {
			return PermEditReply, "edit the reply"
		}
		return "", ""
	}
	if m.ID != "" && slices.ContainsFunc(msgs, func(o schema.Message) bool { return o.ID == m.ID }) {
		return PermHistoryEdit, "replace a stored message"
	}
	if m.Role == schema.RoleAssistant && hasToolUse(m) {
		return PermCallTools, "propose tool calls"
	}
	if m.Role == schema.RoleAssistant && finishing {
		return PermFinish, "answer instead of the model"
	}
	return PermHistoryEdit, "append a message"
}

func hasToolUse(m schema.Message) bool {
	return slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse })
}

func toolInputs(m schema.Message) map[string]string {
	out := map[string]string{}
	for _, b := range m.Content {
		if b.Type == schema.BlockToolUse {
			out[b.ToolCallID] = b.ToolName + "\x00" + string(canonJSON(b.Input))
		}
	}
	return out
}

func sameToolInputs(a, b schema.Message) bool {
	x, y := toolInputs(a), toolInputs(b)
	if len(x) != len(y) {
		return false
	}
	for k, v := range x {
		if y[k] != v {
			return false
		}
	}
	return true
}

func canonJSON(raw json.RawMessage) []byte {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	out, _ := json.Marshal(v)
	return out
}

func (r *restricted) WrapModelCall(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	hook := hookWrapModel
	have := map[string]bool{}
	for _, t := range req.Tools {
		have[t.Spec().Name] = true
	}
	var fromModel []*schema.Message
	var denyErr error
	inner := map[string]bool{} // writes of the layers inside: not this middleware's
	guarded := func(ctx context.Context, rq *ModelRequest) (*ModelResponse, error) {
		if len(fromModel) > 0 && !r.has(PermRejectReply) {
			if err := r.deny(ctx, hook, PermRejectReply, "call the model again"); err != nil {
				denyErr = err
				return nil, err
			}
			return &ModelResponse{Message: fromModel[len(fromModel)-1]}, nil
		}
		cp := *rq
		if !sameModel(cp.Model, req.Model) && !r.has(PermRouteModel) {
			if err := r.deny(ctx, hook, PermRouteModel, "route the call to another model"); err != nil {
				denyErr = err
				return nil, err
			}
			cp.Model = req.Model
		}
		if !r.has(PermGrantTools) {
			var tools []tool.Tool
			for _, t := range cp.Tools {
				if have[t.Spec().Name] {
					tools = append(tools, t)
				} else if err := r.deny(ctx, hook, PermGrantTools, "offer tool "+t.Spec().Name); err != nil {
					denyErr = err
					return nil, err
				}
			}
			cp.Tools = tools
		}
		resp, err := next(ctx, &cp)
		if err == nil && resp != nil && resp.Message != nil {
			m := *resp.Message
			fromModel = append(fromModel, &m)
		}
		if resp != nil {
			for _, w := range resp.Writes {
				inner[w.Channel+"\x00"+string(w.Value)] = true
			}
		}
		return resp, err
	}
	resp, err := r.mw.(WrapModelCallHook).WrapModelCall(ctx, req, guarded)
	if denyErr != nil {
		return nil, denyErr
	}
	if err != nil || resp == nil || resp.Message == nil {
		return resp, err
	}
	out := *resp
	if len(fromModel) == 0 {
		// answered without the model
		need, what := PermFinish, "answer instead of the model"
		if hasToolUse(*resp.Message) {
			need, what = PermCallTools, "propose tool calls"
		}
		if !r.has(need) {
			if err := r.deny(ctx, hook, need, what); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}
	} else {
		orig := fromModel[len(fromModel)-1]
		switch {
		case !sameToolInputs(*orig, *resp.Message) && !r.has(PermPrepareToolInput):
			if err := r.deny(ctx, hook, PermPrepareToolInput, "change tool call input"); err != nil {
				return nil, err
			}
			out.Message = orig
		case TextOf(*orig) != TextOf(*resp.Message) && !r.has(PermEditReply):
			if err := r.deny(ctx, hook, PermEditReply, "edit the reply"); err != nil {
				return nil, err
			}
			out.Message = orig
		}
	}
	var kept []kernel.Write
	for _, w := range out.Writes {
		switch {
		case r.own[w.Channel] || inner[w.Channel+"\x00"+string(w.Value)]:
			kept = append(kept, w)
		case w.Channel == Messages.Name() && r.has(PermHistoryEdit):
			kept = append(kept, w) // a durable history edit
		default:
			if err := r.deny(ctx, hook, PermHistoryEdit, "write to channel "+w.Channel); err != nil {
				return nil, err
			}
		}
	}
	out.Writes = kept
	if need := map[Jump]Permission{JumpEnd: PermFinish, JumpTools: PermCallTools, JumpModel: PermRejectReply}[out.Jump]; need != "" && !r.has(need) {
		if err := r.deny(ctx, hook, need, "jump to "+string(out.Jump)); err != nil {
			return nil, err
		}
		out.Jump = ""
	}
	return &out, nil
}

func (r *restricted) WrapToolCall(ctx context.Context, call *ToolCall, next ToolHandler) (tool.Result, error) {
	hook := hookWrapTool
	called := false
	guarded := func(ctx context.Context, c *ToolCall) (tool.Result, error) {
		called = true
		if string(canonJSON(c.Input)) != string(canonJSON(call.Input)) && !r.has(PermPrepareToolInput) {
			if err := r.deny(ctx, hook, PermPrepareToolInput, "change tool call input"); err != nil {
				return tool.TextResult(err.Error(), true), nil
			}
			cp := *c
			cp.Input = call.Input
			c = &cp
		}
		return next(ctx, c)
	}
	res, err := r.mw.(WrapToolCallHook).WrapToolCall(ctx, call, guarded)
	if err != nil || called || res.IsError || r.has(PermAnswerTool) {
		return res, err // blocking a call with an error result needs no permission
	}
	if err := r.deny(ctx, hook, PermAnswerTool, "answer the call without running "+call.Name); err != nil {
		return tool.TextResult(strings.TrimPrefix(err.Error(), "agentkit: "), true), nil
	}
	return next(ctx, call)
}

var (
	_ BeforeAgentHook   = (*restricted)(nil)
	_ BeforeModelHook   = (*restricted)(nil)
	_ AfterModelHook    = (*restricted)(nil)
	_ AfterAgentHook    = (*restricted)(nil)
	_ WrapModelCallHook = (*restricted)(nil)
	_ WrapToolCallHook  = (*restricted)(nil)
	_ HookLister        = (*restricted)(nil)
)

// sameModel compares two models without panicking on values that are not
// comparable (a model wrapper holding slices or maps).
func sameModel(a, b model.Model) (same bool) {
	defer func() {
		if recover() != nil {
			same = reflect.DeepEqual(a, b)
		}
	}()
	return a == b
}
