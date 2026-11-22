package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// toolGuard is the engine's tool pipeline as agentkit middleware (design
// 23 R4): PreToolUse hooks, approval policy with input classes, ask_user
// (all decided by gate, shared with graph tool nodes), PostToolUse hooks.
// Denied calls are marked with agentkit.DenyTool so their tool_calls row
// records "denied".
type toolGuard struct {
	e   *Engine
	def agent.Definition
}

func (g toolGuard) Name() string { return "engine_tool_guard" }

// WrapModelCall offers the tools registered right now (and only read-only
// ones in plan mode).
func (g toolGuard) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	cp := *r
	cp.Tools = nil
	for _, t := range r.Tools {
		if et, ok := t.(engineTool); ok && !et.registered() {
			continue
		}
		if g.def.Policy.Mode == policy.ModePlan && t.Spec().Effect != tool.EffectReadOnly {
			continue
		}
		cp.Tools = append(cp.Tools, t)
	}
	return next(ctx, &cp)
}

func (g toolGuard) deny(ctx context.Context, text string) (tool.Result, error) {
	agentkit.DenyTool(ctx)
	return *errResult(text), nil
}

func (g toolGuard) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	if ot, ok := c.Tool.(outputTool); ok {
		// the final-answer tool bypasses policy and hooks
		if verr := validateOutput(ot.o, c.Input); verr != nil {
			return outputInvalid(ot.o.Name, verr), nil
		}
		return next(ctx, c)
	}
	notAvailable := fmt.Sprintf("tool %q is not available to this agent right now (it was not offered in this turn); use one of the offered tools", c.Name)
	if c.Tool == nil {
		_, known := g.e.toolFor(g.def, c.Name)
		if !known {
			return next(ctx, c) // unknown: agentkit reports it
		}
		offered, _ := offeredChannel.Lookup(c.State)
		if !slices.Contains(offered, c.Name) {
			return g.deny(ctx, notAvailable) // registered, but not this agent's
		}
		// a tool host middleware added to this turn's request
		cp := *c
		cp.Tool = engineTool{e: g.e, def: g.def, name: c.Name}
		c = &cp
	}
	if et, ok := c.Tool.(engineTool); ok && !et.registered() {
		return next(ctx, c) // unknown: the tool reports it
	}
	if offered, ok := offeredChannel.Lookup(c.State); ok && !slices.Contains(offered, c.Name) && !g.granted(c.Name) {
		return g.deny(ctx, notAvailable)
	}
	ar, _ := kernel.ContextAs[agentRun](ctx)
	// a call the engine already holds (proposed before the loop moved
	// here, or settled by Decide) continues from its record: approved runs
	// with the stored arguments, finished or denied answers with its result
	var rec store.CallRecord
	if err := g.e.readTx(ctx, func(tx store.Tx) (err error) { rec, err = tx.Calls().Get(ctx, ar.scope, c.ID); return }); err == nil {
		switch rec.Status {
		case store.CallPrepared:
			approved := *c
			approved.Input = rec.Input
			return g.post(ctx, ar, c, &approved, next)
		case store.CallDenied:
			agentkit.DenyTool(ctx)
			fallthrough
		case store.CallSucceeded, store.CallFailed:
			if rec.Result != nil {
				return *rec.Result, nil
			}
		}
	}
	spec := c.Tool.Spec()
	hr := g.e.hooksFor(g.def)
	var hk hooks.PreOutcome
	if hr != nil {
		hk = hr.Pre(ctx, c.Name, c.Input, ar.runID, ar.taskID, g.e.cfg.Workdir)
		g.traces(ctx, ar, c.ID, hk.Traces)
	}
	// parallel mutations of one path in a reply: only the first may run
	if p := fileMutationPath(c.Name, c.Input); p != "" && hk.Decision != hooks.DecDeny && earlierMutation(c.State, c.ID, p) {
		hk = hooks.PreOutcome{Decision: hooks.DecDeny, Reason: fmt.Sprintf("parallel file mutations to the same path (%s) in one turn are not allowed; wait for the first edit to complete, then make the next change", p)}
	}
	v := g.e.gate(g.def, spec, c.Name, c.Input, hk)
	if v.Decision == policy.DecisionDeny {
		return g.deny(ctx, v.Deny)
	}
	call := c
	if v.Decision == policy.DecisionAsk {
		d, err := kernel.InterruptForAs[agentkit.Decision](ctx, "guard:"+c.ID, agentkit.ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input,
			Description: v.Reason, Allowed: []agentkit.DecisionType{agentkit.Approve, agentkit.Edit, agentkit.Reject}})
		if err != nil {
			return tool.Result{}, err
		}
		switch d.Type {
		case agentkit.Reject:
			// the engine stored the full denial text on the call
			agentkit.DenyTool(ctx)
			return tool.TextResult(d.Message, true), nil
		case agentkit.Edit:
			edited := *c
			edited.Input = d.Args
			call = &edited
		}
	}
	return g.post(ctx, ar, c, call, next)
}

// offeredChannel holds the tool names the latest model call was offered
// (after every middleware edit): with the definition's own tools, the
// only ones an agent turn may run (the engine's tool grant invariant).
var offeredChannel = kernel.NewReducedChannel("engine_offered_tools", func(_, upd []string) []string { return upd })

// offerRecorder is the innermost wrap_model_call: it records the final
// request's tools with the reply.
type offerRecorder struct{}

func (offerRecorder) Name() string                  { return "engine_offered" }
func (offerRecorder) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{offeredChannel} }
func (offerRecorder) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	names := make([]string, 0, len(r.Tools))
	for _, t := range r.Tools {
		names = append(names, t.Spec().Name)
	}
	resp, err := next(ctx, r)
	if err != nil || resp == nil {
		return resp, err
	}
	out := *resp
	out.Writes = append(append([]kernel.Write(nil), resp.Writes...), offeredChannel.Set(names))
	return &out, nil
}

// granted reports whether the definition grants tool name.
func (g toolGuard) granted(name string) bool {
	if slices.Contains(g.def.Tools, name) {
		return true
	}
	return name == handoffName && len(g.def.Handoffs) > 0
}

// handoffChannel holds a successful handoff of the thread's last step
// (the worker then runs handoffTx).
var handoffChannel = kernel.NewChannel[handoffArgs]("engine_handoff")

func (toolGuard) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{handoffChannel} }

// post runs the tool and its PostToolUse hooks.
func (g toolGuard) post(ctx context.Context, ar agentRun, c, call *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	hr := g.e.hooksFor(g.def)
	res, err := next(ctx, call)
	if err == nil && !res.IsError && c.Name == handoffName && len(g.def.Handoffs) > 0 {
		var h handoffArgs
		if json.Unmarshal(call.Input, &h) == nil {
			// a successful handoff ends this run after the step
			agentkit.ToolWrites(ctx, handoffChannel.Set(h))
			agentkit.ToolEnd(ctx)
		}
	}
	if err != nil || hr == nil {
		return res, err
	}
	po := hr.Post(ctx, c.Name, call.Input, ar.runID, ar.taskID, g.e.cfg.Workdir, textOfResult(res), res.IsError)
	g.traces(ctx, ar, c.ID, po.Traces)
	return prebuilt.ApplyPost(res, po), nil
}

// earlierMutation reports whether a tool_use before callID in its reply
// mutates path p.
func earlierMutation(s kernel.State, callID, p string) bool {
	msgs := agentkit.Messages.Shared(s) // read only
	for i := len(msgs) - 1; i >= 0; i-- {
		var prev []string
		for _, b := range msgs[i].Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			if b.ToolCallID == callID {
				return slices.Contains(prev, p)
			}
			if q := fileMutationPath(b.ToolName, b.Input); q != "" {
				prev = append(prev, q)
			}
		}
	}
	return false
}

func (g toolGuard) traces(ctx context.Context, ar agentRun, callID string, trs []hooks.Trace) {
	for _, tr := range trs {
		tr.CallID = callID
		typ := schema.EventHookRan
		if tr.Err != "" {
			typ = schema.EventHookError
		}
		g.e.emitEvent(ctx, ar.scope, ar.taskID, ar.runID, typ, eventData(tr))
	}
}

// gate decides one call of def: prebuilt.Gate (policy with input classes,
// then PreToolUse hooks) plus ask_user, which always waits for a person
// (any mode) unless denied and never accepts a model-filled answer.
// policyFor merges the host's live permission rules (Config.PolicyRules)
// into a definition's policy for one gate decision.
func (e *Engine) policyFor(def agent.Definition) policy.Config {
	pol := def.Policy
	if e.cfg.PolicyRules != nil {
		pol.Rules = append(slices.Concat(def.Policy.Rules), e.cfg.PolicyRules()...)
	}
	return pol
}

func (e *Engine) gate(def agent.Definition, spec tool.Spec, name string, input json.RawMessage, pre hooks.PreOutcome) prebuilt.Verdict {
	sandboxed := def.Sandbox != "" && def.Sandbox != sandbox.ModeNone
	v := prebuilt.Gate(&prebuilt.PolicyConfig{Policy: e.policyFor(def), Env: policy.Env{Sandboxed: sandboxed, Unsandboxed: e.cfg.RequireSandbox}}, spec, input, pre)
	if name != askUserName || v.Decision == policy.DecisionDeny {
		return v
	}
	if askAnswered(input) {
		return prebuilt.Verdict{Decision: policy.DecisionDeny, Deny: "do not fill \"answer\" yourself — ask the question and wait for the user's answer"}
	}
	return prebuilt.Verdict{Decision: policy.DecisionAsk, Class: "question", Reason: prebuilt.ClassReason("question")}
}
