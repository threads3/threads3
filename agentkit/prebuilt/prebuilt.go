// Package prebuilt is agentkit's middleware catalog (LangChain's built-in
// middleware): limits, retries, fallbacks, refusals, context editing,
// summarization, tool selection and search, PII, rubric grading, tool
// emulation, prompt caching and more. Each constructor returns an
// agentkit.Middleware; combine them freely with your own:
//
//	a, _ := agentkit.New(m, agentkit.WithMiddleware(
//		prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{Run: map[string]int{"search": 5}}),
//		prebuilt.PII(prebuilt.PIIConfig{}),
//	))
//
// Every middleware here is deterministic in the thread's history (a
// recovered or resumed thread repeats the same decisions) and passes the
// mwtest contract suite.
package prebuilt

import (
	"github.com/threads3/framework/model"
	"path"
	"slices"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/schema"
)

// matchGlob reports whether name matches any glob ("*" = all).
func matchGlob(globs []string, name string) bool {
	for _, g := range globs {
		if g == "*" || g == name {
			return true
		}
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}
	return false
}

// isUserInput reports whether m is user input (a user message that is not
// tool results): each one starts a run.
func isUserInput(m schema.Message) bool {
	return m.Role == schema.RoleUser && !slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult })
}

// runStart is the index of the message that started the current run.
func runStart(msgs []schema.Message) int {
	for i := len(msgs) - 1; i >= 0; i-- {
		if isUserInput(msgs[i]) {
			return i
		}
	}
	return 0
}

// estimateTokens sizes a request (system prompt, tool definitions and
// msgs; r nil = msgs only) with the shared estimator (internal/tokens:
// ASCII bytes / 4, one token per other rune, fixed sizes for media).
//
// With a request, the estimate is calibrated on the provider's count
// (LangChain's usage-metadata scaling): the latest reply in msgs that
// reports usage gives actual input tokens / the estimate of what preceded
// it, and the whole estimate is scaled by that ratio, clamped to
// [0.8, 1.25] — the request a reply was measured on may differ from msgs
// (folded or cleared history), so one reading never moves it far.
//
// A model implementing model.TokenEstimator counts instead.
func estimateTokens(r *agentkit.ModelRequest, msgs []schema.Message) int {
	if r != nil {
		if te, ok := r.Model.(model.TokenEstimator); ok {
			req := &model.Request{System: r.System, Messages: msgs}
			for _, t := range r.Tools {
				sp := t.Spec()
				req.Tools = append(req.Tools, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: sp.InputSchema})
			}
			return int(te.EstimateTokens(req))
		}
	}
	n := tokens.Messages(msgs)
	if r == nil {
		return int(n)
	}
	fixed := tokens.Text(r.System)
	for _, t := range r.Tools {
		sp := t.Spec()
		fixed += tokens.Tool(sp.Name, sp.Description, sp.InputSchema)
	}
	return int(float64(n+fixed) * usageScale(msgs, fixed))
}

const minUsageScale, maxUsageScale = 0.8, 1.25

func usageScale(msgs []schema.Message, fixed int64) float64 {
	for i := len(msgs) - 1; i > 0; i-- {
		u := msgs[i].Usage
		if msgs[i].Role != schema.RoleAssistant || u == nil || !u.Known {
			continue
		}
		actual := u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
		approx := tokens.Messages(msgs[:i]) + fixed
		if actual <= 0 || approx <= 0 {
			return 1
		}
		return min(maxUsageScale, max(minUsageScale, float64(actual)/float64(approx)))
	}
	return 1
}
