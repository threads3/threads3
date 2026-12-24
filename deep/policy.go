package deep

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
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

// ApprovalCheck validates an operator-supplied condition against the final
// tool call, including edited arguments. Return a safe, actionable error to
// skip the tool. Checks must be read-only and tolerate repeated attempts.
// Use a conditional operation in the tool itself when atomicity is required.
type ApprovalCheck func(context.Context, tool.Call, json.RawMessage) error

// PolicyConfig configures Policy.
type PolicyConfig struct {
	Policy policy.Config
	Env    policy.Env
	// AllowRespond offers the explicit respond decision in addition to
	// approve, edit and reject. Respond returns operator-authored text as a
	// successful tool result without executing the tool, so hosts that do not
	// want fabricated successful results can leave it disabled.
	AllowRespond bool
	// ApprovalChecks offers ApproveIf and EditIf for the exact tool names
	// configured here. Ordinary approvals and automatic calls are unchanged.
	ApprovalChecks map[string]ApprovalCheck
}

// policyRespondChangeID pins whether a thread's policy approval prompts may
// include the respond decision. Existing threads must replay the exact prompt
// operators originally answered; treating them as version 1 lets their old
// approve/edit/reject waits resume after a binary upgrade instead of failing
// durable execution as a nondeterministic prompt change.
const policyRespondChangeID = "deep-policy-respond"

// Pin each tool separately. Adding a second checked tool later must not
// change a pending prompt for that tool on a thread using the first check.
const policyCheckChangeID = "deep-policy-conditional-approval/"

// RespondResultSource marks a tool_result synthesized from an operator
// respond decision rather than produced by executing the tool. Evidence and
// audit consumers must not treat blocks carrying this source as proof that a
// command, write, or external side effect actually ran.
const RespondResultSource = "deep.approval.respond"

type policyMW struct{ cfg PolicyConfig }

// Policy enforces an agent definition's allow/ask/deny policy on every tool call.
func Policy(cfg PolicyConfig) agent.Middleware {
	cfg.ApprovalChecks = maps.Clone(cfg.ApprovalChecks)
	return policyMW{cfg: cfg}
}

func (policyMW) Name() string { return "policy" }

// WrapModel eagerly initializes the approval prompt versions before the first
// model suspension/completion boundary. If the pin were first written inside a
// later tool call, a perfectly new thread that merely exchanged small talk
// would already look like a pre-upgrade thread and lose the new decisions.
// The wrapper is a no-op for default hosts that do not opt in.
func (p policyMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if c, ok := durable.FromContext(ctx); ok {
			if p.cfg.AllowRespond {
				durable.Version(c, policyRespondChangeID, 1, 2)
			}
			for _, name := range slices.Sorted(maps.Keys(p.cfg.ApprovalChecks)) {
				if p.cfg.ApprovalChecks[name] != nil {
					durable.Version(c, policyCheckChangeID+name, 1, 2)
				}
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
		check := p.cfg.ApprovalChecks[call.Name]
		if check != nil && durable.Version(c, policyCheckChangeID+call.Name, 1, 2) == 2 {
			allowed = append(allowed, ApproveIf, EditIf)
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
		conditional := dec.Type == ApproveIf || dec.Type == EditIf
		if conditional && (len(dec.Condition) == 0 || bytes.Equal(bytes.TrimSpace(dec.Condition), []byte("null"))) {
			return agent.ToolOutcome{Result: tool.TextResult("approval condition required", true)}, nil
		}
		if !conditional && len(dec.Condition) != 0 {
			return agent.ToolOutcome{Result: tool.TextResult("approval condition requires approve_if or edit_if", true)}, nil
		}
		run := func(input json.RawMessage) (agent.ToolOutcome, error) {
			cp := *call
			cp.Input = slices.Clone(input)
			if conditional {
				cp.Tool = checkedTool{Tool: call.Tool, check: check, condition: slices.Clone(dec.Condition)}
			}
			return next(c, &cp)
		}
		switch dec.Type {
		case Approve:
			return next(c, call)
		case ApproveIf:
			if len(dec.Args) != 0 {
				return agent.ToolOutcome{Result: tool.TextResult("approve_if does not accept replacement arguments", true)}, nil
			}
			return run(call.Input)
		case Edit, EditIf:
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
			return run(dec.Args)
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

// Wrap the implementation so that a replayed outcome never consults live
// state. The check runs inside the same durable execution as the tool, after
// validation, policy evaluation and any secret substitution.
type checkedTool struct {
	tool.Tool
	check     ApprovalCheck
	condition json.RawMessage
}

func (t checkedTool) Execute(ctx context.Context, call tool.Call) (tool.Result, error) {
	view := call
	view.Input = slices.Clone(call.Input)
	view.HiddenPaths = slices.Clone(call.HiddenPaths)
	view.HiddenReadable = slices.Clone(call.HiddenReadable)
	err := t.check(ctx, view, slices.Clone(t.condition))
	if ctx.Err() != nil {
		return tool.Result{}, ctx.Err()
	}
	if err != nil {
		return tool.TextResult("approval condition failed: "+err.Error(), true), nil
	}
	return t.Tool.Execute(ctx, call)
}
