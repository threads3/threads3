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
	"strings"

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

func textOf(blocks []schema.Block) string {
	var b strings.Builder
	for _, bl := range blocks {
		if bl.Type == schema.BlockText {
			b.WriteString(bl.Text)
		}
	}
	return b.String()
}

func lastUserText(msgs []schema.Message) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleUser {
			if t := textOf(msgs[i].Content); t != "" {
				return t
			}
		}
	}
	return ""
}

// estimateTokens is a rough size of messages (4 bytes per token).
func estimateTokens(system string, msgs []schema.Message) int {
	n := len(system)
	for _, m := range msgs {
		for _, b := range m.Content {
			n += len(b.Text) + len(b.Input) + len(textOf(b.Content)) + 16
		}
	}
	return n / 4
}
