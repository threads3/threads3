package prebuilt

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// PolicyConfig configures Policy.
type PolicyConfig struct {
	Policy policy.Config
	// Env carries facts the decision depends on (Sandboxed).
	Env policy.Env
}

// Policy applies the engine's approval policy to every tool call (modes
// suggest / auto-edit / full-auto / plan, rules with globs, command
// prefixes and input classes): allow runs the tool, deny returns an error
// result, ask pauses the call for a human with an agentkit approval
// request (answer it with agentkit.Decide; edits are checked again and a
// denied edit is refused). Unknown tools and calls the agent may not make
// are left to the agent.
func Policy(cfg PolicyConfig) agentkit.Middleware { return policyMW{cfg} }

type policyMW struct{ cfg PolicyConfig }

func (policyMW) Name() string { return "policy" }

// WrapModelCall offers only read-only tools in plan mode (the rest would
// be denied anyway).
func (p policyMW) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if p.cfg.Policy.Mode != policy.ModePlan {
		return next(ctx, r)
	}
	cp := *r
	cp.Tools = nil
	for _, t := range r.Tools {
		if t.Spec().Effect == tool.EffectReadOnly {
			cp.Tools = append(cp.Tools, t)
		}
	}
	return next(ctx, &cp)
}

func (p policyMW) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	return policyWrap(p.cfg)(ctx, c, next)
}

func policyWrap(cfg PolicyConfig) func(context.Context, *agentkit.ToolCall, agentkit.ToolHandler) (tool.Result, error) {
	return func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		if c.Tool == nil {
			return next(ctx, c)
		}
		spec := c.Tool.Spec()
		v := Gate(&cfg, spec, c.Input, hooks.PreOutcome{})
		switch v.Decision {
		case policy.DecisionAllow:
			return next(ctx, c)
		case policy.DecisionDeny:
			return tool.TextResult(v.Deny, true), nil
		}
		reason := v.Reason
		if reason == "" {
			reason = fmt.Sprintf("%s (%s) needs approval", c.Name, spec.Effect)
		}
		allowed := []agentkit.DecisionType{agentkit.Approve, agentkit.Edit, agentkit.Reject}
		d, err := kernel.InterruptForAs[agentkit.Decision](ctx, "policy:"+c.ID, agentkit.ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input,
			Description: reason, Allowed: allowed})
		if err != nil {
			return tool.Result{}, err
		}
		switch d.Type {
		case agentkit.Approve:
			return next(ctx, c)
		case agentkit.Edit:
			if !json.Valid(d.Args) {
				return tool.TextResult("the edited arguments are not valid JSON", true), nil
			}
			if err := tool.Validate(spec, d.Args); err != nil {
				return tool.TextResult("the edited arguments are invalid: "+err.Error(), true), nil
			}
			if ev := Gate(&cfg, spec, d.Args, hooks.PreOutcome{}); ev.Decision == policy.DecisionDeny {
				return tool.TextResult(ev.Deny, true), nil
			}
			edited := *c
			edited.Input = d.Args
			return next(ctx, &edited)
		case agentkit.Reject:
			return tool.TextResult(RejectText(d.Message), true), nil
		default:
			return tool.TextResult(fmt.Sprintf("decision %q is not allowed for %s", d.Type, c.Name), true), nil
		}
	}
}

// HookRunner runs PreToolUse / PostToolUse hooks (hooks.Runner, the
// declarative hooks.Policy runner, or the engine's merged runner).
type HookRunner interface {
	Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome
	Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) hooks.PostOutcome
}

// Hooks runs tool hooks around every call (Claude Code-style hooks): a
// PreToolUse deny blocks the call with its reason, ask pauses it for a
// human (agentkit.Decide), PostToolUse appends to or rewrites the result.
// Hooks only tighten: they never allow what Policy denies.
func Hooks(r HookRunner, workdir string) agentkit.Middleware {
	return agentkit.WrapToolCall("hooks", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		thread := ""
		if c.Runtime != nil {
			thread = c.Runtime.Thread
		}
		var spec tool.Spec
		if c.Tool != nil {
			spec = c.Tool.Spec()
		}
		v := Gate(nil, spec, c.Input, r.Pre(ctx, c.Name, c.Input, thread, thread, workdir))
		switch v.Decision {
		case policy.DecisionDeny:
			return tool.TextResult(v.Deny, true), nil
		case policy.DecisionAsk:
			d, err := kernel.InterruptForAs[agentkit.Decision](ctx, "hook:"+c.ID, agentkit.ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input,
				Description: v.Reason, Allowed: []agentkit.DecisionType{agentkit.Approve, agentkit.Reject}})
			if err != nil {
				return tool.Result{}, err
			}
			if d.Type != agentkit.Approve {
				return tool.TextResult(RejectText(d.Message), true), nil
			}
		}
		res, err := next(ctx, c)
		if err != nil {
			return res, err
		}
		return ApplyPost(res, r.Post(ctx, c.Name, c.Input, thread, thread, workdir, resultText(res), res.IsError)), nil
	})
}

func resultText(r tool.Result) string { return schema.Text(r.Content) }
