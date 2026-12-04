package deep

import (
	"context"
	"slices"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep/internal/hostbridge"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/tool"
)

// GeneralPrompt is the general-purpose sub-agent's default instructions.
const GeneralPrompt = "You are a sub-agent completing a delegated task. Work autonomously; the parent agent only sees your final message, so end with a concise, complete report of what you did and found."

func init() {
	hostbridge.WithCompaction = func(mw agentkit.Middleware) any {
		return Option(func(c *config) error { c.compaction = mw; return nil })
	}
	hostbridge.WithLean = func() any {
		return Option(func(c *config) error { c.lean = true; return nil })
	}
	hostbridge.WithSubAgentMiddleware = func(ms ...agentkit.Middleware) any {
		return Option(func(c *config) error { c.subMW = append(slices.Clone(c.subMW), ms...); return nil })
	}
	hostbridge.WithHostSkills = func(cat func(context.Context) *skills.Catalog, resolve func(string, *agentkit.Runtime) []tool.Tool) any {
		return Option(func(c *config) error { c.skillCat, c.skillRes, c.skillGate = cat, resolve, true; return nil })
	}
	hostbridge.WithMemoryTools = func(ts []tool.Tool) any {
		return Option(func(c *config) error { c.memTools = ts; return nil })
	}
	hostbridge.MarkHostedSubAgent = func(sub any) any {
		s := sub.(SubAgent)
		s.hosted = true
		return s
	}
	hostbridge.SubAgentTools = func() []tool.Tool {
		return append((&subAgents{}).Tools(), newAsyncSubAgents(nil, 0, 0).Tools()...)
	}
}
