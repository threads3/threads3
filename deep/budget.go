package deep

import (
	"context"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/schema"
)

// BudgetConfig bounds one run (the work since the last user input).
type BudgetConfig struct {
	MaxTurns        int
	MaxInputTokens  int
	MaxOutputTokens int
	MaxDuration     time.Duration
}

type budgetMW struct{ cfg BudgetConfig }

// Budget gives an exhausted run one tool-free wrap-up reply and then ends it.
func Budget(cfg BudgetConfig) agent.Middleware { return budgetMW{cfg: cfg} }

func (budgetMW) Name() string { return "budget" }

func runMessages(msgs []schema.Message) []schema.Message {
	start := 0
	for i, m := range msgs {
		if m.Role == schema.RoleUser && turnBoundary(m) {
			start = i
		}
	}
	return msgs[start:]
}

func (b budgetMW) exhausted(msgs []schema.Message) bool {
	turns := 0
	var in, out int64
	var start time.Time
	for _, m := range runMessages(msgs) {
		if start.IsZero() && m.Role == schema.RoleUser {
			start = m.CreatedAt
		}
		if m.Role != schema.RoleAssistant {
			continue
		}
		turns++
		if m.Usage != nil && m.Usage.Known {
			in += m.Usage.InputTokens + m.Usage.CacheReadTokens + m.Usage.CacheWriteTokens
			out += m.Usage.OutputTokens + m.Usage.ReasoningTokens
		}
	}
	if b.cfg.MaxTurns > 0 && turns >= b.cfg.MaxTurns {
		return true
	}
	if b.cfg.MaxInputTokens > 0 && in >= int64(b.cfg.MaxInputTokens) {
		return true
	}
	if b.cfg.MaxOutputTokens > 0 && out >= int64(b.cfg.MaxOutputTokens) {
		return true
	}
	return b.cfg.MaxDuration > 0 && !start.IsZero() && time.Since(start) >= b.cfg.MaxDuration
}

func (b budgetMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if !b.exhausted(req.Messages) {
			return next(ctx, req)
		}
		wrapped := false
		for _, m := range req.Messages {
			if m.ID == "budget-wrapup" {
				wrapped = true
			}
		}
		if !wrapped {
			cp := *req
			cp.Tools, cp.ToolChoice = nil, "none"
			cp.Messages = append(append([]schema.Message(nil), req.Messages...), schema.Message{ID: "budget-wrapup", Role: schema.RoleUser,
				Content: []schema.Block{{Type: schema.BlockText, Text: "The run budget is exhausted. Give one concise final answer with what you have; do not call tools."}}})
			resp, err := next(ctx, &cp)
			if resp != nil {
				resp.End = true
			}
			return resp, err
		}
		resp, err := next(ctx, req)
		if resp != nil {
			resp.End = true
		}
		return resp, err
	}
}
