package evals

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Result is one target response. ToolCalls is the ordered model-requested
// tool trajectory observed for the input turn.
type Result struct {
	Text      string          `json:"text"`
	Output    json.RawMessage `json:"output,omitempty"`
	ToolCalls []ToolCall      `json:"tool_calls,omitempty"`
	Usage     *schema.Usage   `json:"usage,omitempty"`
	CostUSD   float64         `json:"cost_usd,omitempty"`
	Turns     int             `json:"turns,omitempty"`
	CostKnown bool            `json:"cost_known,omitempty"`
}

// ToolCall records one requested tool invocation.
type ToolCall struct {
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input,omitempty"`
}

// Target creates an isolated evaluation session for every case or repeat.
type Target interface {
	NewSession(context.Context) (Session, error)
}

// Session is one stateful target conversation.
type Session interface {
	Send(ctx context.Context, input string) (Result, error)
}

// TargetFunc adapts a stateless function to Target.
type TargetFunc func(ctx context.Context, input string) (string, error)

// NewSession implements Target.
func (f TargetFunc) NewSession(context.Context) (Session, error) {
	if f == nil {
		return nil, errors.New("evals: nil target func")
	}
	return funcSession{send: func(ctx context.Context, input string) (Result, error) {
		text, err := f(ctx, input)
		return Result{Text: text}, err
	}}, nil
}

// OutputTargetFunc adapts a stateless function whose return value is either
// a string answer or a JSON-marshalable structured output.
type OutputTargetFunc func(ctx context.Context, input string) (any, error)

// NewSession implements Target.
func (f OutputTargetFunc) NewSession(context.Context) (Session, error) {
	if f == nil {
		return nil, errors.New("evals: nil output target func")
	}
	return funcSession{send: func(ctx context.Context, input string) (Result, error) {
		v, err := f(ctx, input)
		if err != nil {
			return Result{}, err
		}
		if text, ok := v.(string); ok {
			return Result{Text: text}, nil
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return Result{}, err
		}
		return Result{Text: string(raw), Output: raw}, nil
	}}, nil
}

type funcSession struct {
	send func(context.Context, string) (Result, error)
}

func (s funcSession) Send(ctx context.Context, input string) (Result, error) {
	return s.send(ctx, input)
}

// AgentTarget evaluates a durable agent. Each session is a fresh thread.
func AgentTarget(a *agent.Agent, opts ...AgentTargetOption) Target {
	at := &agentTarget{agent: a, pricing: model.DefaultPricing()}
	for _, opt := range opts {
		opt(at)
	}
	return at
}

// AgentTargetOption configures AgentTarget.
type AgentTargetOption func(*agentTarget)

// AgentPricing sets the token price table used to fill CostUSD.
func AgentPricing(table model.PriceTable) AgentTargetOption {
	return func(t *agentTarget) { t.pricing = table }
}

type agentTarget struct {
	agent   *agent.Agent
	pricing model.PriceTable
}

func (t *agentTarget) NewSession(context.Context) (Session, error) {
	if t == nil || t.agent == nil {
		return nil, errors.New("evals: nil agent target")
	}
	return &agentSession{agent: t.agent, pricing: t.pricing, thread: id.New("eval")}, nil
}

type agentSession struct {
	agent   *agent.Agent
	pricing model.PriceTable
	thread  string
	seenSeq int64
}

func (s *agentSession) Send(ctx context.Context, input string) (Result, error) {
	res, err := s.agent.Invoke(ctx, s.thread, agent.Prompt(input))
	if res == nil {
		return Result{}, err
	}
	s.thread = res.Thread
	out := Result{Text: res.Text(), Output: append(json.RawMessage(nil), res.Output...), Usage: res.Usage}
	entries, entriesErr := s.agent.Entries(ctx, s.thread)
	if entriesErr != nil {
		if err != nil {
			return out, errors.Join(err, entriesErr)
		}
		return out, entriesErr
	}
	for _, entry := range entries {
		if entry.Type != log.Message.Name() || entry.Seq <= s.seenSeq {
			continue
		}
		var msg schema.Message
		if json.Unmarshal(entry.Data, &msg) != nil {
			continue
		}
		if msg.Role == schema.RoleAssistant {
			for _, b := range msg.Content {
				if b.Type == schema.BlockToolUse {
					out.ToolCalls = append(out.ToolCalls, ToolCall{Name: b.ToolName, Input: append(json.RawMessage(nil), b.Input...)})
				}
			}
		}
		s.seenSeq = entry.Seq
	}
	if res.Usage != nil && len(s.pricing) != 0 {
		if p, ok := s.pricing.Lookup(s.agent.ModelInfo()); ok {
			out.CostUSD, out.CostKnown = p.Cost(*res.Usage)
		}
	}
	return out, err
}
