package deep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/internal/toolflow"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// PolicyConfig configures Policy.
type PolicyConfig struct {
	Policy policy.Config
	Env    policy.Env
}

type policyMW struct{ cfg PolicyConfig }

// Policy enforces an agent definition's allow/ask/deny policy on every tool call.
func Policy(cfg PolicyConfig) agent.Middleware { return policyMW{cfg: cfg} }

func (policyMW) Name() string { return "policy" }

func policyApprovalKey(call *agent.ToolCall) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", call.ID, call.Sequence)))
	return "deep/policy-approval/" + hex.EncodeToString(sum[:16])
}

func denyText(spec tool.Spec) string {
	if spec.Effect != tool.EffectReadOnly {
		return "tool call denied by policy: " + spec.Name + " changes state in plan mode"
	}
	return "tool call denied by policy: " + spec.Name
}

func (p policyMW) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		if call.Tool == nil {
			return next(c, call)
		}
		spec := call.Tool.Spec()
		decide := func(step string, input json.RawMessage) (policy.Decision, error) {
			evaluate := func(context.Context) (policy.Decision, error) {
				return policy.Evaluate(p.cfg.Policy, spec, input, p.cfg.Env), nil
			}
			if journaled, _ := c.Value(toolflow.Journaled{}).(bool); !journaled {
				return evaluate(c)
			}
			return durable.Step(c, step, evaluate)
		}
		decision, err := decide("policy", call.Input)
		if err != nil {
			return agent.ToolOutcome{}, err
		}
		switch decision {
		case policy.DecisionAllow:
			return next(c, call)
		case policy.DecisionDeny:
			return agent.ToolOutcome{Result: tool.Result{IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: denyText(spec)}}}}, nil
		}
		req := ApprovalRequest{CallID: call.ID, Tool: call.Name, Args: secretflow.RedactJSON(c, call.Input),
			Description: "policy requires approval for " + call.Name, Allowed: []DecisionType{Approve, Edit, Reject}}
		dec, err := durable.Await[Decision](c, policyApprovalKey(call), req)
		if err != nil {
			return agent.ToolOutcome{}, err
		}
		switch dec.Type {
		case Approve:
			return next(c, call)
		case Edit:
			if err := tool.Validate(spec, dec.Args); err != nil {
				return agent.ToolOutcome{Result: tool.TextResult("edited arguments are invalid: "+err.Error(), true)}, nil
			}
			edited, err := decide("policy-edit", dec.Args)
			if err != nil {
				return agent.ToolOutcome{}, err
			}
			if edited == policy.DecisionDeny {
				return agent.ToolOutcome{Result: tool.TextResult("edited arguments are still denied by policy", true)}, nil
			}
			cp := *call
			cp.Input = append(json.RawMessage(nil), dec.Args...)
			return next(c, &cp)
		default:
			text := "tool call rejected"
			if dec.Message != "" {
				text += ": " + dec.Message
			}
			return agent.ToolOutcome{Result: tool.Result{IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: strings.TrimSpace(text)}}}}, nil
		}
	}
}
