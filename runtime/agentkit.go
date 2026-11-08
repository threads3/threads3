package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// AgentkitOptions configures AsAgentkit.
type AgentkitOptions struct {
	// Scope and Definition are what the hooks see as ModelCall.Scope /
	// Definition (tenant, agent name, budgets...).
	Scope      string
	Definition agent.Definition
	// Models resolves ModelCall.UseModel names (nil = routing is noted
	// and ignored).
	Models func(name string) (model.Model, bool)
	// LoadState, when set, reads the chain's State from the host (the
	// engine's task-level state) instead of the thread; writes still go to
	// the runtime_middleware_state channel, which the host projects.
	LoadState func(ctx context.Context) *State
	// NoToolWrap skips wrap_tool_call (the host's tool executor runs it).
	NoToolWrap bool
	// NoTools leaves the chain's bundled tools to the host.
	NoTools bool
	// Hosted: the host runs the tool hooks (before/after_tool_call,
	// wrap_tool_call) and after_agent itself (the engine's pipeline).
	Hosted bool
	// Notes, when set, records the chain's notes (default: streamed as
	// custom events); Timing receives each prepared model call (hook
	// timings).
	Notes  func(ctx context.Context, notes []MiddlewareNote)
	Timing func(ctx context.Context, c *ModelCall)
	// History, when set, is what ModelCall.History() returns (the host's
	// stored active context with its seqs); HistoryEdit commits a proposed
	// edit and returns the new context (nil = rejected; the note is on the
	// call), or exit when the run ended (fail-closed rejection).
	History     func(ctx context.Context) []HistoryMessage
	HistoryEdit func(ctx context.Context, c *ModelCall) (folded []schema.Message, exit bool, err error)
	// Resolve turns a tool a hook added to the request (unrestricted host
	// code may grant tools) into a tool; nil = such additions are dropped.
	Resolve func(name string) (tool.Tool, bool)
}

// Kernel channels of the adapted chain.
var (
	// mwState is the chain's durable State as its write log (folded by
	// NewState exactly like the engine's middleware.state events).
	mwState = kernel.NewReducedChannel("runtime_middleware_state", kernel.Append[StateWrite])
	// mwTurn is the model call count since the last input (first turn =
	// before_agent runs).
	mwTurn = kernel.NewChannel[int]("runtime_middleware_turn")
)

// AsAgentkit runs a runtime middleware chain inside an agentkit agent with
// the engine's semantics — hook order, FailMode, permissions, notes,
// durable State, Finish / CallTools / Retry / UseModel / history edits,
// prepare_tool_call, tool guards and wrappers — so govern built-ins,
// custom and external middleware work on the kernel unchanged:
//
//	a, _ := agentkit.New(m, agentkit.WithMiddleware(runtime.AsAgentkit(chain, runtime.AgentkitOptions{})))
//
// The mapping: system_prompt + before_agent + before_model, wrap_model_call
// and after_model run inside agentkit's wrap_model_call (they edit the
// request and the reply, never stored state); prepare_tool_call rewrites
// the reply's tool_use input before it is persisted; before_tool_call →
// deny (error result) or ask (a kernel interrupt answered with
// agentkit.Decide); wrap_tool_call nests around the tool; after_tool_call
// rewrites the result; after_agent observes the end. State writes commit
// with the model reply / the tool result. Notes are streamed as custom
// events {"middleware_notes": [...]}.
func AsAgentkit(mws []Middleware, opt AgentkitOptions) agentkit.Middleware {
	return &chainAdapter{mws: append([]Middleware(nil), mws...), opt: opt}
}

type chainAdapter struct {
	mws []Middleware
	opt AgentkitOptions
}

func (a *chainAdapter) Name() string { return "runtime_chain" }

func (a *chainAdapter) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{mwState, mwTurn} }

func (a *chainAdapter) Tools() []tool.Tool {
	if a.opt.NoTools {
		return nil
	}
	var out []tool.Tool
	seen := map[string]bool{}
	for _, m := range a.mws {
		if mt, ok := Unwrap(m).(MiddlewareTools); ok {
			for _, t := range mt.Tools() {
				if n := t.Spec().Name; !seen[n] {
					seen[n] = true
					out = append(out, t)
				}
			}
		}
	}
	return out
}

// BeforeAgent starts a new input: the next model call is the first turn.
func (a *chainAdapter) BeforeAgent(_ context.Context, c *agentkit.Context) error {
	c.Write(mwTurn.Set(0))
	return nil
}

func (a *chainAdapter) AfterAgent(ctx context.Context, c *agentkit.Context) error {
	if !hasHook(a.mws, "after_agent") {
		return nil
	}
	res := &agentkit.Result{Messages: c.Messages()}
	r := AgentResult{Scope: a.opt.Scope, TaskID: c.Thread, RunID: c.Thread, Definition: a.opt.Definition, Status: "succeeded", Result: res.Text()}
	var notes []MiddlewareNote
	for i := len(a.mws) - 1; i >= 0; i-- {
		h, ok := Unwrap(a.mws[i]).(AfterAgentHook)
		if !ok || !takesPart(a.mws[i], "after_agent") {
			continue
		}
		if err := protect(func() error { return h.AfterAgent(ctx, r) }); err != nil {
			notes = append(notes, MiddlewareNote{Middleware: a.mws[i].Name(), Hook: "after_agent", Note: "error: " + err.Error(), Decision: DecisionError})
		}
	}
	a.emit(ctx, notes)
	return nil
}

// errRunEnded stops a thread whose run the host already finalized.
var errRunEnded = errors.New("runtime: the run already ended")

func emitNotes(ctx context.Context, notes []MiddlewareNote) {
	if len(notes) > 0 {
		kernel.Emit(ctx, map[string]any{"middleware_notes": notes})
	}
}

func (a *chainAdapter) emit(ctx context.Context, notes []MiddlewareNote) {
	if a.opt.Notes != nil {
		if len(notes) > 0 {
			a.opt.Notes(ctx, notes)
		}
		return
	}
	emitNotes(ctx, notes)
}

func toolDefs(ts []tool.Tool) []model.ToolDef {
	out := make([]model.ToolDef, len(ts))
	for i, t := range ts {
		s := t.Spec()
		out[i] = model.ToolDef{Name: s.Name, Description: s.Description, InputSchema: s.InputSchema}
	}
	return out
}

func (a *chainAdapter) WrapModelCall(ctx context.Context, req *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	info, _ := kernel.Info(ctx)
	turn := mwTurn.Get(req.State) + 1
	st := a.state(ctx, req.State)
	msgs := req.Messages
	var extra []kernel.Write
	var notes []MiddlewareNote
	defer func() { a.emit(ctx, notes) }()

	prepare := func() *ModelCall {
		c := &ModelCall{Scope: a.opt.Scope, TaskID: info.ThreadID, RunID: info.ThreadID, Turn: turn, Definition: a.opt.Definition,
			Model: req.Model, Capabilities: req.Model.Capabilities(), State: st,
			Request: &model.Request{System: req.System, Messages: msgs, Tools: toolDefs(req.Tools), ToolChoice: req.ToolChoice, ResponseFormat: req.ResponseFormat},
			registry: func() []tool.Spec {
				out := make([]tool.Spec, len(req.Tools))
				for i, t := range req.Tools {
					out[i] = t.Spec()
				}
				return out
			}}
		if a.opt.History != nil {
			c.history = a.opt.History(ctx)
		} else {
			for i, m := range msgs {
				c.history = append(c.history, HistoryMessage{Seq: int64(i + 1), Message: m})
			}
		}
		runBeforeModel(ctx, a.mws, c, turn == 1)
		if a.opt.Timing != nil {
			a.opt.Timing(ctx, c)
		}
		return c
	}
	c := prepare()
	if c.edit != nil && c.failed == nil && a.opt.HistoryEdit != nil {
		folded, exit, err := a.opt.HistoryEdit(ctx, c)
		switch {
		case err != nil:
			return nil, err
		case exit:
			notes = append(notes, c.notes...)
			c.notes = nil
			return nil, errRunEnded
		case folded != nil:
			// the host committed the fold; the thread catches up and the
			// turn is prepared again on it
			notes = append(notes, c.notes...)
			msgs = folded
			extra = append(extra, agentkit.Messages.Set(append([]schema.Message{{ID: agentkit.RemoveAll}}, folded...)), compacted.Set(1))
			st = a.state(ctx, req.State)
			c = prepare()
		}
		c.edit = nil
	}
	if c.edit != nil && c.failed == nil {
		folded, err := a.applyEdit(msgs, *c.edit)
		if err != nil {
			c.notes = append(c.notes, MiddlewareNote{Middleware: c.editBy, Hook: "before_model", Note: "history edit refused: " + err.Error(), Decision: DecisionError})
			if failsClosed(a.byName(c.editBy), false) {
				c.failed = middlewareFailure(c.editBy, "before_model", err)
			}
		} else {
			// the fold is a durable write; the turn is prepared again on it
			// and the discarded preparation's state writes are dropped
			notes = append(notes, c.notes...)
			msgs = folded
			extra = append(extra, agentkit.Messages.Set(append([]schema.Message{{ID: agentkit.RemoveAll}}, folded...)))
			st = a.state(ctx, req.State)
			c = prepare()
		}
	}
	notes = append(notes, c.notes...)
	c.notes = nil
	if c.failed != nil {
		return nil, c.failed
	}

	var msg *schema.Message
	var inner []kernel.Write
	switch {
	case c.finish != nil:
		m := agentkit.AssistantText(*c.finish)
		msg = &m
	case c.calls != nil:
		msg = plannedReply(c.calls, time.Now().UTC())
	default:
		m := req.Model
		if c.useModel != "" {
			if a.opt.Models != nil {
				if routed, ok := a.opt.Models(c.useModel); ok {
					m = routed
				} else {
					notes = append(notes, MiddlewareNote{Hook: "before_model", Note: "unknown model " + c.useModel + " ignored", Decision: DecisionError})
				}
			}
		}
		call := wrapModel(a.mws, c, func(ctx context.Context, r *model.Request) (*schema.Message, error) {
			nr := *req
			nr.Model, nr.System, nr.Messages, nr.ToolChoice, nr.ResponseFormat = m, r.System, r.Messages, r.ToolChoice, r.ResponseFormat
			nr.Tools = offered(req.Tools, r.Tools)
			if a.opt.Resolve != nil {
				have := toolNameSet(toolDefs(nr.Tools))
				for _, d := range r.Tools {
					if !have[d.Name] {
						if t, ok := a.opt.Resolve(d.Name); ok {
							nr.Tools = append(nr.Tools, t)
						}
					}
				}
			}
			resp, err := next(ctx, &nr)
			if err != nil {
				return nil, err
			}
			inner = append(inner, resp.Writes...)
			return resp.Message, nil
		})
		for retries := 0; ; retries++ {
			reply, err := call(ctx, c.Request)
			if err != nil {
				return nil, err
			}
			runAfterModel(ctx, a.mws, c, reply)
			notes = append(notes, c.notes...)
			c.notes = nil
			if c.failed != nil {
				return nil, c.failed
			}
			msg = reply
			if c.retry == nil || hasToolUse(reply) || retries >= maxModelRetries {
				break
			}
			feedback := *c.retry
			c.retry = nil
			c.Request.Messages = append(append([]schema.Message(nil), c.Request.Messages...), *reply, agentkit.UserText(feedback))
		}
		var pnotes []MiddlewareNote
		specOf := func(name string) tool.Spec {
			for _, t := range req.Tools {
				if t.Spec().Name == name {
					return t.Spec()
				}
			}
			return tool.Spec{Name: name}
		}
		if err := prepareCalls(ctx, a.mws, specOf, a.opt.Scope, info.ThreadID, info.ThreadID, msg, st, &pnotes); err != nil {
			notes = append(notes, pnotes...)
			return nil, err
		}
		notes = append(notes, pnotes...)
	}
	writes := append(extra, inner...)
	writes = append(writes, mwTurn.Set(turn))
	if ws := st.PendingWrites(); len(ws) > 0 {
		writes = append(writes, mwState.Set(ws))
	}
	return &agentkit.ModelResponse{Message: msg, Writes: writes}, nil
}

// offered keeps the agent tools a hook left in the request's tool list.
func offered(all []tool.Tool, defs []model.ToolDef) []tool.Tool {
	keep := toolNameSet(defs)
	var out []tool.Tool
	for _, t := range all {
		if keep[t.Spec().Name] {
			out = append(out, t)
		}
	}
	return out
}

func (a *chainAdapter) byName(name string) Middleware {
	for _, m := range a.mws {
		if m.Name() == name {
			return m
		}
	}
	return Bundle(name)
}

// applyEdit folds msgs through e.ThroughSeq (1-based index) into a summary
// message, refusing a tail that would break tool_use/tool_result pairing.
func (a *chainAdapter) applyEdit(msgs []schema.Message, e HistoryEdit) ([]schema.Message, error) {
	if e.Summary == "" {
		return nil, fmt.Errorf("empty summary")
	}
	if e.ThroughSeq < 1 || int(e.ThroughSeq) > len(msgs) {
		return nil, fmt.Errorf("seq %d is not in the active context", e.ThroughSeq)
	}
	tail := msgs[e.ThroughSeq:]
	if len(tail) > 0 && onlyResults(tail[0]) {
		return nil, fmt.Errorf("the kept tail starts with tool results whose calls were folded")
	}
	return append([]schema.Message{agentkit.UserText(e.Summary)}, tail...), nil
}

func onlyResults(m schema.Message) bool {
	if m.Role != schema.RoleUser || len(m.Content) == 0 {
		return false
	}
	for _, b := range m.Content {
		if b.Type != schema.BlockToolResult {
			return false
		}
	}
	return true
}

// Hooks lists the agentkit hooks the adapter takes part in (a hosted
// chain leaves tool hooks and after_agent to the host).
func (a *chainAdapter) Hooks() []string {
	if a.opt.Hosted {
		return []string{"before_agent", "wrap_model_call"}
	}
	return []string{"before_agent", "wrap_model_call", "wrap_tool_call", "after_agent"}
}

// state is the chain's State: the host's, or folded from the thread.
func (a *chainAdapter) state(ctx context.Context, s kernel.State) *State {
	if a.opt.LoadState != nil {
		return a.opt.LoadState(ctx)
	}
	return NewState(mwState.Get(s)...)
}

func (a *chainAdapter) WrapToolCall(ctx context.Context, call *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	info, _ := kernel.Info(ctx)
	st := a.state(ctx, call.State)
	var notes []MiddlewareNote
	defer func() { a.emit(ctx, notes) }()
	spec := tool.Spec{Name: call.Name}
	if call.Tool != nil {
		spec = call.Tool.Spec()
	}
	tc := &ToolCall{Scope: a.opt.Scope, TaskID: info.ThreadID, RunID: info.ThreadID, CallID: call.ID, Spec: spec, Input: call.Input,
		Attempt: info.Attempt, Prior: priorCalls(agentkit.Messages.Get(call.State), call.ID), State: st, notes: &notes}
	input := call.Input

	pre := preGuards(ctx, a.mws, tc)
	switch pre.Decision {
	case hooks.DecDeny:
		return tool.TextResult("tool call denied by middleware: "+pre.Reason, true), nil
	case hooks.DecAsk:
		d, err := kernel.InterruptAs[agentkit.Decision](ctx, agentkit.ApprovalRequest{CallID: call.ID, Tool: call.Name, Args: call.Input,
			Description: pre.Reason, Allowed: []agentkit.DecisionType{agentkit.Approve, agentkit.Edit, agentkit.Reject}})
		if err != nil {
			return tool.Result{}, err
		}
		switch d.Type {
		case agentkit.Approve:
		case agentkit.Edit:
			if !isJSONObject(d.Args) {
				return tool.TextResult("the edited arguments are not a JSON object", true), nil
			}
			input = d.Args
			tc.Input = d.Args
		default:
			return tool.TextResult(strings.TrimSpace("tool call denied by the user: "+d.Message), true), nil
		}
	}

	run := func(ctx context.Context) (tool.Result, error) {
		c := *call
		c.Input = input
		return next(ctx, &c)
	}
	if !a.opt.NoToolWrap {
		run = wrapTool(a.mws, tc, run)
	}
	res, err := run(ctx)
	if err != nil {
		return res, err
	}
	if hasHook(a.mws, "after_tool_call") {
		post := postGuards(ctx, a.mws, tc, resultText(res), res.IsError)
		if post.Text != nil {
			replaceText(&res, *post.Text)
		}
		if post.Append != "" {
			res.Content = append(res.Content, schema.Block{Type: schema.BlockText, Text: post.Append})
		}
		res.IsError = res.IsError || post.IsError
	}
	if ws := st.PendingWrites(); len(ws) > 0 {
		agentkit.ToolWrites(ctx, mwState.Set(ws))
	}
	return res, nil
}

// priorCalls counts the thread's earlier tool calls by name: Task = the
// whole thread, Run = since the last user input; calls up to the current
// one in message order (parallel siblings after it are not "earlier") —
// what the engine derives from its call records.
func priorCalls(msgs []schema.Message, current string) CallCounts {
	out := CallCounts{Run: map[string]int{}, Task: map[string]int{}}
	for _, m := range msgs {
		if m.Role == schema.RoleUser && !onlyResults(m) {
			out.Run = map[string]int{} // a new input starts a new run
		}
		for _, b := range m.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			if b.ToolCallID == current {
				return out
			}
			out.Run[b.ToolName]++
			out.Task[b.ToolName]++
		}
	}
	return out
}

// resultText is the text the engine's after_tool_call guards see.
func resultText(r tool.Result) string {
	var s string
	for _, b := range r.Content {
		s += b.Text
	}
	return s
}

var (
	_ agentkit.WrapModelCallHook = (*chainAdapter)(nil)
	_ agentkit.WrapToolCallHook  = (*chainAdapter)(nil)
	_ agentkit.BeforeAgentHook   = (*chainAdapter)(nil)
	_ agentkit.AfterAgentHook    = (*chainAdapter)(nil)
	_ agentkit.ToolProvider      = (*chainAdapter)(nil)
	_ agentkit.ChannelProvider   = (*chainAdapter)(nil)
)
