package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"time"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// DecisionType is a human verdict on a tool call.
type DecisionType string

const (
	Approve DecisionType = "approve"
	Edit    DecisionType = "edit"
	Reject  DecisionType = "reject"
)

// Decision answers an ApprovalRequest (the resume value).
type Decision struct {
	Type DecisionType `json:"type"`
	// Args replaces the call's input (Edit).
	Args json.RawMessage `json:"args,omitempty"`
	// Message is returned to the model (Reject).
	Message string `json:"message,omitempty"`
}

// ApprovalRequest is the interrupt value of a paused tool call.
type ApprovalRequest struct {
	CallID      string          `json:"call_id"`
	Tool        string          `json:"tool"`
	Args        json.RawMessage `json:"args"`
	Description string          `json:"description,omitempty"`
	Allowed     []DecisionType  `json:"allowed"`
	// Agent and Nested are set when a sub-agent's calls wait: Nested holds
	// its pending requests by their interrupt IDs (Decide answers them).
	Agent  string                     `json:"agent,omitempty"`
	Nested map[string]ApprovalRequest `json:"nested,omitempty"`
}

// InterruptConfig configures approval for one tool (empty Allowed = all).
type InterruptConfig struct {
	Allowed     []DecisionType
	Description string
}

// HumanInTheLoop pauses the listed tools (by name or path.Match glob,
// "*" = every tool) for a Decision (LangChain's HumanInTheLoopMiddleware).
// Each paused call is one interrupt; answer them with Decide.
func HumanInTheLoop(rules map[string]InterruptConfig) Middleware {
	return WrapToolCall("human_in_the_loop", func(ctx context.Context, c *ToolCall, next ToolHandler) (tool.Result, error) {
		rule, ok := matchRule(rules, c.Name)
		if !ok {
			return next(ctx, c)
		}
		allowed := rule.Allowed
		if len(allowed) == 0 {
			allowed = []DecisionType{Approve, Edit, Reject}
		}
		d, err := kernel.InterruptAs[Decision](ctx, ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input, Description: rule.Description, Allowed: allowed})
		if err != nil {
			return tool.Result{}, err
		}
		if !slices.Contains(allowed, d.Type) {
			return tool.TextResult(fmt.Sprintf("decision %q is not allowed for %s", d.Type, c.Name), true), nil
		}
		switch d.Type {
		case Approve:
			return next(ctx, c)
		case Edit:
			if !json.Valid(d.Args) {
				return tool.TextResult("the edited arguments are not valid JSON", true), nil
			}
			edited := *c
			edited.Input = d.Args
			return next(ctx, &edited)
		default:
			msg := "The user rejected this tool call."
			if d.Message != "" {
				msg += " " + d.Message
			}
			return tool.TextResult(msg, true), nil
		}
	})
}

func matchRule(rules map[string]InterruptConfig, name string) (InterruptConfig, bool) {
	if r, ok := rules[name]; ok {
		return r, true
	}
	for pat, r := range rules {
		if ok, _ := path.Match(pat, name); ok {
			return r, true
		}
	}
	return InterruptConfig{}, false
}

// Requests decodes a result's pending approval requests, keyed by
// interrupt ID.
func Requests(r *Result) map[string]ApprovalRequest {
	out := map[string]ApprovalRequest{}
	for _, it := range r.Interrupts {
		var req ApprovalRequest
		if json.Unmarshal(it.Value, &req) == nil && (req.Tool != "" || req.Nested != nil) {
			out[it.ID] = req
		}
	}
	return out
}

// Decide answers every pending interrupt of r: decide returns the
// decision per tool-call request (sub-agent requests are answered
// through, at any depth).
func Decide(r *Result, decide func(ApprovalRequest) Decision) Input {
	m := map[string]any{}
	for id, req := range Requests(r) {
		m[id] = answer(req, decide)
	}
	return kernel.ResumeEach(m)
}

func answer(req ApprovalRequest, decide func(ApprovalRequest) Decision) any {
	if req.Nested == nil {
		return decide(req)
	}
	m := map[string]any{}
	for id, n := range req.Nested {
		m[id] = answer(n, decide)
	}
	return m
}

// ApproveAll answers every pending interrupt of r with Approve.
func ApproveAll(r *Result) Input {
	return Decide(r, func(ApprovalRequest) Decision { return Decision{Type: Approve} })
}

// ModelFallback tries the fallback models in order when the call fails
// (LangChain's ModelFallbackMiddleware).
func ModelFallback(fallbacks ...model.Model) Middleware {
	return WrapModelCall("model_fallback", func(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error) {
		resp, err := next(ctx, req)
		for _, m := range fallbacks {
			if err == nil || ctx.Err() != nil {
				break
			}
			r := *req
			r.Model = m
			var ferr error
			if resp, ferr = next(ctx, &r); ferr != nil {
				err = errors.Join(err, ferr)
			} else {
				err = nil
			}
		}
		return resp, err
	})
}

// ModelRetry retries a failing model call with exponential backoff.
func ModelRetry(attempts int, initial time.Duration) Middleware {
	return WrapModelCall("model_retry", func(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error) {
		wait := initial
		for i := 1; ; i++ {
			resp, err := next(ctx, req)
			if err == nil || i >= attempts || ctx.Err() != nil {
				return resp, err
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
			wait *= 2
		}
	})
}

// modelCalls counts model calls per thread (ModelCallLimit).
var modelCalls = kernel.NewReducedChannel("model_calls", kernel.Sum[int])

type callLimit struct{ limit int }

// ModelCallLimit ends the loop with a note once a thread made limit model
// calls (LangChain's ModelCallLimitMiddleware with exit_behavior=end).
func ModelCallLimit(limit int) Middleware { return callLimit{limit} }

func (callLimit) Name() string                  { return "model_call_limit" }
func (callLimit) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{modelCalls} }
func (m callLimit) BeforeModel(_ context.Context, c *Context) error {
	if modelCalls.Get(c.State) >= m.limit {
		c.Write(Messages.Set([]schema.Message{AssistantText(fmt.Sprintf("Stopped: the model call limit (%d) was reached.", m.limit))}))
		c.JumpTo(JumpEnd)
		return nil
	}
	c.Write(modelCalls.Set(1))
	return nil
}

var (
	_ WrapToolCallHook = wrapToolFunc{}
	_ BeforeModelHook  = callLimit{}
	_ ChannelProvider  = callLimit{}
)
