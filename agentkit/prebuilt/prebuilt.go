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
func estimateTokens(r *agentkit.ModelRequest, msgs []schema.Message) int {
	n := tokens.Messages(msgs)
	if r != nil {
		n += tokens.Text(r.System)
		for _, t := range r.Tools {
			sp := t.Spec()
			n += tokens.Tool(sp.Name, sp.Description, sp.InputSchema)
		}
	}
	return int(n)
}
