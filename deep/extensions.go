package deep

import (
	"errors"
	"fmt"
	"slices"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/ext"
)

// tailNames are the built-ins deep appends after user middleware (main
// agent) or adds itself (sub-agents): a same-named extension middleware
// would be silently replaced — or replace deep's own approval gate — so
// WithExtensions refuses it.
func tailNames() []string {
	return []string{NameSkills, memoryTools(nil).Name(), prebuilt.PromptCaching("5m").Name(), NameMemory,
		agentkit.HumanInTheLoop(nil).Name(), prebuilt.UnsupportedContent().Name(), prebuilt.ModelRefusal(true).Name()}
}

// WithExtensions installs the tools and middleware of an extension Host
// (package ext) on the agent and its sub-agents: its event seam, prompt
// sections and middleware are added like WithMiddleware (and like
// sub-agent middleware), its tools join WithTools. A middleware named like
// a core built-in (todo_list, filesystem, …) replaces it; one named like a
// built-in deep adds after user middleware (skills, memory_tools,
// prompt_caching, memory, human_in_the_loop, unsupported_content,
// model_refusal) is an error — configure those through deep's options.
// Tools, prompts and middleware are captured now — rebuild the agent when
// h.Version changes; event handlers are looked up per call.
func WithExtensions(h *ext.Host) Option {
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
		c.tools = append(c.tools, h.Tools()...)
		c.middleware = append(c.middleware, mws...)
		c.subMW = append(c.subMW, mws...)
		return nil
	}
}
