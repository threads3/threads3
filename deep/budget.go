package deep

import (
	"context"
	"fmt"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/usagecost"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// BudgetConfig bounds one run (the work since the last user input).
//
// Token and cost accounting use the durable thread entries when the middleware
// runs inside an agent model step. This is intentionally different from looking
// only at the model-visible request: compaction removes old messages from the
// request, but it must not reset a run budget. Usage copied from delegated
// sub-agent threads is included once it has committed with the corresponding
// synchronous task result, so that form of delegation is not a budget escape
// hatch.
//
// Cost accounting is necessarily best-effort. Providers that do not report
// usage, and models without a price card, cannot contribute to MaxCostUSD;
// the budget never invents a price for unknown usage.
type BudgetConfig struct {
	// MaxTurns caps model calls in the run. Sub-agent model calls copied into
	// the parent's usage rollup count as well, because otherwise a parent can
	// fan out unbounded model work through delegation.
	MaxTurns int
	// MaxInputTokens bounds cumulative input-side tokens (input plus
	// cache-read/cache-write) reported by providers.
	MaxInputTokens int
	// MaxOutputTokens bounds cumulative provider-reported output tokens.
	// OutputTokens already includes reasoning when present.
	MaxOutputTokens int
	// MaxDuration bounds wall-clock time since the user input opened this run.
	// Approval and recovery waits are included deliberately: the limit is an
	// operational deadline, not an estimate of active CPU time.
	MaxDuration time.Duration
	// MaxCostUSD bounds catalog-priced cumulative model cost. Unknown or
	// unpriced usage cannot be enforced and therefore does not count toward
	// this limit.
	MaxCostUSD float64
	// Catalog prices usage for MaxCostUSD. Nil uses catalog.DefaultCatalog.
	Catalog catalog.Catalog
}

// BudgetUsage is committed usage in the current run before a model call.
// The current request, in-flight tools and future calls are excluded.
// Accounting follows BudgetConfig, including cache and delegated usage.
// Tokens and costs are best-effort when usage or prices are unavailable.
type BudgetUsage struct {
	Turns                     int
	InputTokens, OutputTokens int64
	CostUSD                   float64
	// StartedAt is the latest user boundary, or zero if unknown.
	StartedAt time.Time
}

type budgetUsageKey struct{}

// BudgetUsageOf returns a snapshot inside a model handler wrapped by Budget,
// including its final tool-free wrap-up. It returns false outside that scope.
// Place an observing middleware after Budget to read the snapshot. Reading
// does not reserve capacity, change limits, or add messages to the thread.
func BudgetUsageOf(ctx context.Context) (BudgetUsage, bool) {
	u, ok := ctx.Value(budgetUsageKey{}).(BudgetUsage)
	return u, ok
}

type budgetMW struct{ cfg BudgetConfig }

// Budget gives an exhausted run one tool-free wrap-up reply and then ends it.
// The wrap-up is intentionally soft enforcement: it gives the model a chance
// to return evidence already collected instead of discarding the whole run,
// while preventing further tool calls or continued looping.
func Budget(cfg BudgetConfig) agent.Middleware { return budgetMW{cfg: cfg} }

func (budgetMW) Name() string { return "budget" }

func budgetUserBoundary(m schema.Message) bool {
	return m.Role == schema.RoleUser && turnBoundary(m) && !agent.IsInternalUserMessage(m)
}

func runMessages(msgs []schema.Message) []schema.Message {
	start := 0
	for i, m := range msgs {
		if budgetUserBoundary(m) {
			start = i
		}
	}
	return msgs[start:]
}

type budgetTotals struct {
	turns        int
	inputTokens  int64
	outputTokens int64
	start        time.Time
	costUSD      float64
}

// addMessage records one assistant message as a model turn and, when the
// provider reported usage, as token and cost consumption.
func (t *budgetTotals) addMessage(cost *usagecost.Aggregator, m schema.Message) {
	t.turns++
	t.addTokens(cost, m.Provider, m.Model, m.Usage)
}

// addUsage records usage telemetry that is not itself an assistant message,
// such as summarization or a delegated model call copied into this thread.
// Sub-agent rollup entries created from assistant messages also count as
// turns; auxiliary records do not because they are not agent loop decisions.
func (t *budgetTotals) addUsage(cost *usagecost.Aggregator, d log.UsageData) {
	if d.Kind == "subagent" {
		t.turns++
	}
	t.addTokens(cost, d.Provider, d.Model, &d.Usage)
}

func (t *budgetTotals) addTokens(cost *usagecost.Aggregator, provider, model string, u *schema.Usage) {
	cost.Add(provider, model, u)
	if u != nil && u.Known {
		t.inputTokens += u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
		t.outputTokens += u.OutputTokens
	}
}

// totalsFromMessages is the fallback used outside a durable agent runtime.
// It preserves the original middleware behavior for direct unit use, while
// the runtime path below is the durable and compaction-resistant one.
func totalsFromMessages(cat catalog.Catalog, msgs []schema.Message) budgetTotals {
	cost := usagecost.New(cat)
	var out budgetTotals
	for _, m := range runMessages(msgs) {
		if out.start.IsZero() && m.Role == schema.RoleUser {
			out.start = m.CreatedAt
		}
		if m.Role == schema.RoleAssistant {
			out.addMessage(cost, m)
		}
	}
	out.costUSD = cost.Summary().CostUSD
	return out
}

// totalsFromEntries reconstructs the current run from the durable branch.
// A fresh user message resets all counters; later assistant messages and
// usage telemetry accumulate until the next user input. Compaction entries
// do not erase the underlying messages here, unlike the model-visible
// projection, so compacting a long coding run cannot accidentally refund its
// already-spent budget.
func totalsFromEntries(cat catalog.Catalog, entries []log.Entry) (budgetTotals, error) {
	cost := usagecost.New(cat)
	var out budgetTotals
	reset := func(at time.Time) {
		cost = usagecost.New(cat)
		out = budgetTotals{start: at}
	}
	for _, e := range entries {
		switch e.Type {
		case log.Message.Name():
			m, err := log.Message.Decode(e)
			if err != nil {
				return budgetTotals{}, err
			}
			at := m.CreatedAt
			if at.IsZero() {
				at = e.Time
			}
			if budgetUserBoundary(m) {
				reset(at)
				continue
			}
			if m.Role == schema.RoleAssistant {
				out.addMessage(cost, m)
			}
		case log.Usage.Name():
			d, err := log.Usage.Decode(e)
			if err != nil {
				return budgetTotals{}, err
			}
			out.addUsage(cost, d)
		}
	}
	out.costUSD = cost.Summary().CostUSD
	return out, nil
}

// pendingInputBoundary finds user input that is already present in the model
// request but not yet present as a durable conversation message. Steering is
// the important case: the runtime deliberately commits inbox copies in the same
// batch as the assistant reply, so a pre-call durable scan cannot see them as
// messages yet. Treating them as absent would let the pre-steering budget force
// a wrap-up before the model ever acts on the new guidance.
func pendingInputBoundary(entries []log.Entry, msgs []schema.Message) (time.Time, bool, error) {
	durableMessages := map[string]bool{}
	durableEntries := map[string]bool{}
	entryTimes := map[string]time.Time{}
	for _, e := range entries {
		durableEntries[e.ID] = true
		entryTimes[e.ID] = e.Time
		if !log.Message.Is(e) {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil {
			return time.Time{}, false, err
		}
		durableMessages[m.ID] = true
	}
	var latest time.Time
	found := false
	for _, m := range msgs {
		// Projected compaction and branch summaries reuse their source entry
		// ID as the message ID. They are context derived from existing history,
		// not fresh input, so both message IDs and raw entry IDs count as
		// durable here. Inbox copies intentionally do not match either set:
		// their IDs are inbox-<source entry id> precisely because they are not
		// committed conversation messages yet.
		if !budgetUserBoundary(m) || durableMessages[m.ID] || durableEntries[m.ID] {
			continue
		}
		at := m.CreatedAt
		// Inbox copies are named inbox-<source entry id> by the agent runtime.
		// The source entry is durable before the model step starts and has the
		// real steering timestamp; use it instead of the commit time of the
		// future assistant response, especially for MaxDuration.
		if source, ok := id.InboxSourceID(m.ID); ok {
			if entryAt, ok := entryTimes[source]; ok {
				at = entryAt
			}
		}
		latest = at
		found = true
	}
	return latest, found, nil
}

func (b budgetMW) totals(ctx context.Context, msgs []schema.Message) (budgetTotals, error) {
	if rt := agent.RuntimeOf(ctx); rt != nil && len(rt.Entries) != 0 {
		totals, err := totalsFromEntries(b.cfg.Catalog, rt.Entries)
		if err != nil {
			return budgetTotals{}, err
		}
		if at, pending, err := pendingInputBoundary(rt.Entries, msgs); err != nil {
			return budgetTotals{}, err
		} else if pending {
			// No committed usage can belong to the new input yet: its first
			// assistant response is the call currently being wrapped. Start a
			// fresh zeroed run at the steering timestamp.
			return budgetTotals{start: at}, nil
		}
		return totals, nil
	}
	return totalsFromMessages(b.cfg.Catalog, msgs), nil
}

// BudgetExhaustedData records the first binding limit before the tool-free
// wrap-up call. It does not include usage from the wrap-up itself. Reason
// identifies the unit for Used and Limit. Duration is measured in seconds.
type BudgetExhaustedData struct {
	Reason string  `json:"reason"` // turns, input_tokens, output_tokens, cost_usd, duration_seconds
	Used   float64 `json:"used"`
	Limit  float64 `json:"limit"`
}

// BudgetExhausted is committed with a budget-forced final answer. Consumers
// can distinguish a partial handoff from a normal finish without inspecting
// generated text or changing the provider's stop reason.
var BudgetExhausted = log.Register[BudgetExhaustedData]("deep.budget_exhausted", func(d BudgetExhaustedData) error {
	switch d.Reason {
	case "turns", "input_tokens", "output_tokens", "cost_usd", "duration_seconds":
	default:
		return fmt.Errorf("unknown budget reason %q", d.Reason)
	}
	if d.Limit <= 0 || d.Used < d.Limit {
		return fmt.Errorf("invalid budget exhaustion %v/%v", d.Used, d.Limit)
	}
	return nil
})

func (b budgetMW) exhausted(t budgetTotals) *BudgetExhaustedData {
	if b.cfg.MaxTurns > 0 && t.turns >= b.cfg.MaxTurns {
		return &BudgetExhaustedData{"turns", float64(t.turns), float64(b.cfg.MaxTurns)}
	}
	if b.cfg.MaxInputTokens > 0 && t.inputTokens >= int64(b.cfg.MaxInputTokens) {
		return &BudgetExhaustedData{"input_tokens", float64(t.inputTokens), float64(b.cfg.MaxInputTokens)}
	}
	if b.cfg.MaxOutputTokens > 0 && t.outputTokens >= int64(b.cfg.MaxOutputTokens) {
		return &BudgetExhaustedData{"output_tokens", float64(t.outputTokens), float64(b.cfg.MaxOutputTokens)}
	}
	if b.cfg.MaxCostUSD > 0 && t.costUSD >= b.cfg.MaxCostUSD {
		return &BudgetExhaustedData{"cost_usd", t.costUSD, b.cfg.MaxCostUSD}
	}
	if b.cfg.MaxDuration > 0 && !t.start.IsZero() {
		if elapsed := time.Since(t.start); elapsed >= b.cfg.MaxDuration {
			return &BudgetExhaustedData{"duration_seconds", elapsed.Seconds(), b.cfg.MaxDuration.Seconds()}
		}
	}
	return nil
}

func (b budgetMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		totals, err := b.totals(ctx, req.Messages)
		if err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, budgetUsageKey{}, BudgetUsage{
			Turns: totals.turns, InputTokens: totals.inputTokens, OutputTokens: totals.outputTokens,
			CostUSD: totals.costUSD, StartedAt: totals.start,
		})
		hit := b.exhausted(totals)
		if hit == nil {
			return next(ctx, req)
		}
		cp := *req
		cp.Tools, cp.ToolChoice = nil, "none"
		wrapped := false
		for _, m := range req.Messages {
			if m.ID == "budget-wrapup" {
				wrapped = true
				break
			}
		}
		if !wrapped {
			cp.Messages = append(append([]schema.Message(nil), req.Messages...), schema.Message{ID: "budget-wrapup", Role: schema.RoleUser,
				Content: []schema.Block{{Type: schema.BlockText, Text: "The run budget is exhausted. Give one concise final answer with what you have; do not call tools."}}})
		}
		resp, err := next(ctx, &cp)
		if err != nil || resp == nil {
			return resp, err
		}
		entry, err := BudgetExhausted.New(*hit)
		if err != nil {
			return nil, err
		}
		resp.Entries = append(resp.Entries, entry)
		resp.End = true
		return resp, nil
	}
}
