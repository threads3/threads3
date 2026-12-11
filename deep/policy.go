package deep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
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
	// AllowRespond offers the explicit respond decision in addition to
	// approve, edit and reject. Respond returns operator-authored text as a
	// successful tool result without executing the tool, so hosts that do not
	// want fabricated successful results can leave it disabled.
	AllowRespond bool
}

// policyRespondChangeID pins whether a thread's policy approval prompts may
// include the respond decision. Existing threads must replay the exact prompt
// operators originally answered; treating them as version 1 lets their old
// approve/edit/reject waits resume after a binary upgrade instead of failing
// durable execution as a nondeterministic prompt change.
const policyRespondChangeID = "deep-policy-respond"

// RespondResultSource marks a tool_result synthesized from an operator
// respond decision rather than produced by executing the tool. Evidence and
// audit consumers must not treat blocks carrying this source as proof that a
// command, write, or external side effect actually ran.
const RespondResultSource = "deep.approval.respond"

type policyMW struct{ cfg PolicyConfig }

// Policy enforces an agent definition's allow/ask/deny policy on every tool call.
func Policy(cfg PolicyConfig) agent.Middleware { return policyMW{cfg: cfg} }

func (policyMW) Name() string { return "policy" }

// WrapModel eagerly initializes the respond prompt version before the first
// model suspension/completion boundary. If the pin were first written inside a
// later tool call, a perfectly new thread that merely exchanged small talk
// would already look like a pre-upgrade thread and permanently lose respond.
// The wrapper is a no-op for default hosts that do not opt in.
func (p policyMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if p.cfg.AllowRespond {
			if c, ok := durable.FromContext(ctx); ok {
				durable.Version(c, policyRespondChangeID, 1, 2)
			}
		}
		return next(ctx, req)
	}
}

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
		allowed := []DecisionType{Approve, Edit, Reject}
		if p.cfg.AllowRespond && durable.Version(c, policyRespondChangeID, 1, 2) == 2 {
			allowed = append(allowed, Respond)
		}
		req := ApprovalRequest{CallID: call.ID, Tool: call.Name, Args: secretflow.RedactJSON(c, call.Input),
			Description: "policy requires approval for " + call.Name, Allowed: allowed}
		dec, err := durable.Await[Decision](c, policyApprovalKey(call), req)
		if err != nil {
			return agent.ToolOutcome{}, err
		}
		if !slices.Contains(allowed, dec.Type) {
			return agent.ToolOutcome{Result: tool.TextResult("tool call answer type "+string(dec.Type)+" is not allowed", true)}, nil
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
		case Respond:
			return agent.ToolOutcome{Result: tool.TextResult(dec.Message, false), ResultSource: RespondResultSource}, nil
		default:
			text := "tool call rejected"
			if dec.Message != "" {
				text += ": " + dec.Message
			}
			return agent.ToolOutcome{Result: tool.Result{IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: strings.TrimSpace(text)}}}}, nil
		}
	}
}
