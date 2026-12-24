package deep

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// DecisionType is one answer to an ApprovalRequest.
type DecisionType string

const (
	Approve DecisionType = "approve"
	Edit    DecisionType = "edit"
	Reject  DecisionType = "reject"
	// ApproveIf and EditIf run only when the host's execution-time
	// precondition passes. A worker that does not offer these distinct
	// decisions must never treat them as unconditional approval.
	ApproveIf DecisionType = "approve_if"
	EditIf    DecisionType = "edit_if"
	// Respond answers the call in the tool's place: Message becomes the
	// tool's successful result and the tool does not run.
	Respond DecisionType = "respond"
)

// Decision answers an ApprovalRequest.
type Decision struct {
	Type DecisionType `json:"type"`
	// Args replaces the call's input (Edit or EditIf).
	Args json.RawMessage `json:"args,omitempty"`
	// Message is returned to the model (Reject: as the reason; Respond:
	// as the tool's result).
	Message string `json:"message,omitempty"`
	// Condition is opaque JSON for ApproveIf or EditIf. It is part of
	// the durable answer and must never contain credentials.
	Condition json.RawMessage `json:"condition,omitempty"`
}

// ApprovalRequest is the durable prompt of a paused tool call.
type ApprovalRequest struct {
	CallID      string          `json:"call_id"`
	Tool        string          `json:"tool"`
	Args        json.RawMessage `json:"args"`
	Description string          `json:"description,omitempty"`
	Allowed     []DecisionType  `json:"allowed"`
	// Agent and Nested are set when a sub-agent's calls wait: Nested holds
	// its pending requests by their await keys.
	Agent  string                     `json:"agent,omitempty"`
	Nested map[string]ApprovalRequest `json:"nested,omitempty"`
}

// InterruptConfig configures approval for one tool (empty Allowed =
// approve, edit, reject; Respond must be listed).
type InterruptConfig struct {
	Allowed     []DecisionType
	Description string
	// When, if set, pauses only the calls it returns true for.
	When func(*agent.ToolCall) bool `json:"-"`
}

func approvalKey(call *agent.ToolCall) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", call.ID, call.Sequence)))
	return "deep/approval/" + hex.EncodeToString(sum[:16])
}

func interruptMatch(patterns map[string]InterruptConfig, name string) (InterruptConfig, bool) {
	if cfg, ok := patterns[name]; ok {
		return cfg, true
	}
	keys := make([]string, 0, len(patterns))
	for pat := range patterns {
		keys = append(keys, pat)
	}
	slices.Sort(keys)
	for _, pat := range keys {
		if ok, _ := path.Match(pat, name); ok {
			return patterns[pat], true
		}
	}
	return InterruptConfig{}, false
}

type humanInTheLoop struct {
	rules map[string]InterruptConfig
}

// HumanInTheLoop pauses matching tool calls for a human decision.
func HumanInTheLoop(rules map[string]InterruptConfig) agent.Middleware {
	cp := make(map[string]InterruptConfig, len(rules))
	for k, v := range rules {
		cp[k] = v
	}
	return humanInTheLoop{rules: cp}
}

func (humanInTheLoop) Name() string { return "human_in_the_loop" }

func (h humanInTheLoop) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		cfg, ok := interruptMatch(h.rules, call.Name)
		if !ok || cfg.When != nil && !cfg.When(call) {
			return next(c, call)
		}
		allowed := append([]DecisionType(nil), cfg.Allowed...)
		if len(allowed) == 0 {
			allowed = []DecisionType{Approve, Edit, Reject}
		}
		req := ApprovalRequest{CallID: call.ID, Tool: call.Name, Args: secretflow.RedactJSON(c, call.Input),
			Description: cfg.Description, Allowed: allowed}
		dec, err := durable.Await[Decision](c, approvalKey(call), req)
		if err != nil {
			return agent.ToolOutcome{}, err
		}
		if !slices.Contains(allowed, dec.Type) {
			return agent.ToolOutcome{Result: tool.TextResult("tool call answer type "+string(dec.Type)+" is not allowed", true)}, nil
		}
		if len(dec.Condition) != 0 {
			return agent.ToolOutcome{Result: tool.TextResult("approval conditions require a configured policy check", true)}, nil
		}
		switch dec.Type {
		case Approve:
			return next(c, call)
		case Edit:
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
			return agent.ToolOutcome{Result: tool.Result{IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}, nil
		}
	}
}
