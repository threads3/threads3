package prebuilt

import (
	"context"
	"fmt"
	"slices"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// CostBudgetConfig configures CostBudget.
type CostBudgetConfig struct {
	// MaxCostUSD is the hard USD budget cap (<= 0 disables the hard cap).
	MaxCostUSD float64
	// SoftFraction (0..1, default 0.8 when FallbackModel is set) switches
	// model calls to FallbackModel once accumulated spend reaches
	// MaxCostUSD * SoftFraction.
	SoftFraction float64
	// FallbackModel is used once the soft threshold is reached.
	FallbackModel model.Model
	// Pricing maps model names/globs to per-million-token USD rates
	// (nil defaults to model.DefaultPricing()).
	Pricing model.PriceTable
	// Scope is "run" (since the last user input, default) or "thread"
	// (entire thread history).
	Scope string
	// WrapUpPrompt is appended to the final tool-free call once MaxCostUSD
	// is reached (default: concise wrap-up directive).
	WrapUpPrompt string
}

const defaultCostWrapUp = "You have reached your cost budget for this request. Do not call any tools; provide the best concise final answer using what you already have."

// CostBudget tracks estimated USD spend from stored assistant reply usage
// (using Pricing, defaulting to model.DefaultPricing()). Once spend reaches
// SoftFraction*MaxCostUSD it routes subsequent calls to FallbackModel (when
// set); once spend reaches MaxCostUSD it runs one final tool-free wrap-up
// call and ends the loop.
func CostBudget(cfg CostBudgetConfig) agentkit.Middleware {
	if cfg.Pricing == nil {
		cfg.Pricing = model.DefaultPricing()
	}
	if cfg.SoftFraction <= 0 {
		cfg.SoftFraction = 0.8
	}
	if cfg.WrapUpPrompt == "" {
		cfg.WrapUpPrompt = defaultCostWrapUp
	}
	if cfg.Scope == "" {
		cfg.Scope = "run"
	}
	return &costBudgetMW{cfg: cfg}
}

type costBudgetMW struct{ cfg CostBudgetConfig }

func (*costBudgetMW) Name() string { return "cost_budget" }

func (m *costBudgetMW) spend(msgs []schema.Message, defaultInfo model.Info) float64 {
	start := 0
	if m.cfg.Scope != "thread" {
		start = runStart(msgs)
	}
	var total float64
	for _, msg := range msgs[start:] {
		if msg.Role != schema.RoleAssistant || msg.Usage == nil || !msg.Usage.Known {
			continue
		}
		info := defaultInfo
		if msg.Model != "" {
			info.Model = msg.Model
		}
		p, ok := m.cfg.Pricing.Lookup(info)
		if !ok {
			// Also try bare model name without provider prefix if msg.Model came from a fallback.
			p, ok = m.cfg.Pricing.Lookup(model.Info{Model: info.Model})
		}
		if !ok {
			continue
		}
		if c, ok := p.Cost(*msg.Usage); ok {
			total += c
		}
	}
	return total
}

func (m *costBudgetMW) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if m.cfg.MaxCostUSD <= 0 {
		return next(ctx, r)
	}
	spent := m.spend(r.Messages, r.Model.Info())
	if spent >= m.cfg.MaxCostUSD {
		req := *r
		if m.cfg.FallbackModel != nil {
			req.Model = m.cfg.FallbackModel
		}
		req.Tools = nil
		req.ToolChoice = ""
		req.Messages = append(slices.Clip(r.Messages), schema.Message{
			ID:      "cost-budget-wrapup",
			Role:    schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: m.cfg.WrapUpPrompt}},
		})
		agentkit.EmitNote(ctx, agentkit.Note{
			Middleware: m.Name(),
			Hook:       "wrap_model_call",
			Note:       fmt.Sprintf("cost budget reached ($%.4f / $%.4f): wrapping up", spent, m.cfg.MaxCostUSD),
		})
		resp, err := next(ctx, &req)
		if err != nil {
			return nil, err
		}
		if resp != nil {
			cp := *resp
			cp.Jump = agentkit.JumpEnd
			return &cp, nil
		}
		return resp, nil
	}
	if m.cfg.FallbackModel != nil && spent >= m.cfg.MaxCostUSD*m.cfg.SoftFraction {
		req := *r
		req.Model = m.cfg.FallbackModel
		agentkit.EmitNote(ctx, agentkit.Note{
			Middleware: m.Name(),
			Hook:       "wrap_model_call",
			Note:       fmt.Sprintf("soft cost threshold reached ($%.4f / $%.4f): routing to %s", spent, m.cfg.MaxCostUSD, m.cfg.FallbackModel.Info().Model),
		})
		return next(ctx, &req)
	}
	return next(ctx, r)
}
