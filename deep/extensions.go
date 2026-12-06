package deep

import (
	"errors"
	"fmt"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/tool"
)

// tailNames are the built-ins deep appends after user middleware (main
// agent) or adds itself (sub-agents): a same-named extension middleware
// would be silently replaced — or replace deep's own approval gate — so
// WithExtensions refuses it.
func tailNames() []string {
	return []string{NameSkills, memoryTools(nil).Name(), "prompt_caching", NameMemory,
		"human_in_the_loop", "unsupported_content", "context_pipeline", "model_refusal"}
}

// WithExtensions installs the tools and middleware of an extension Host
// (package ext) on the agent and its sub-agents: its event seam, prompt
// sections and middleware are added like WithMiddleware (and like
// sub-agent middleware), its tools join WithTools. A middleware named like
// a core built-in (todo_list, filesystem, …) replaces it; one named like a
// built-in deep adds after user middleware (skills, memory_tools,
// prompt_caching, memory, human_in_the_loop, unsupported_content,
// model_refusal) is an error — configure those through deep's options.
// Tool transforms adapt contributed tools to the caller's execution
// environment (for example sandbox injection) and apply in order.
// Tools, prompts and middleware are captured now — rebuild the agent when
// h.Version changes; event handlers are looked up per call.
func WithExtensions(h *ext.Host, transforms ...func(tool.Tool) tool.Tool) Option {
	return func(c *config) error {
		if h == nil {
			return errors.New("deep: WithExtensions(nil)")
		}
		mws := h.Middleware()
		reserved := tailNames()
		for _, mw := range mws {
			if slices.Contains(reserved, mw.Name()) {
				return fmt.Errorf("deep: WithExtensions: middleware %q is a deep built-in that extensions cannot replace", mw.Name())
			}
		}
		c.extensions = h
		for _, t := range h.Tools() {
			for _, transform := range transforms {
				if transform != nil {
					t = transform(t)
				}
			}
			c.tools = append(c.tools, t)
		}
		amws := make([]agent.Middleware, 0, len(mws))
		amws = append(amws, mws...)
		c.middleware = append(c.middleware, amws...)
		c.subMW = append(c.subMW, amws...)
		return nil
	}
}
