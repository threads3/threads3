package deep

import (
	"errors"

	"github.com/threads3/threads3/ext"
)

// WithExtensions installs the tools and middleware of an extension Host
// (package ext): its event seam, prompt sections and middleware run after
// the built-in core (a middleware named like a built-in replaces it), its
// tools join WithTools. Tools, prompts and middleware are captured now —
// rebuild the agent when h.Version changes; event handlers are looked up
// per call.
func WithExtensions(h *ext.Host) Option {
	return func(c *config) error {
		if h == nil {
			return errors.New("deep: WithExtensions(nil)")
		}
		c.tools = append(c.tools, h.Tools()...)
		c.middleware = append(c.middleware, h.Middleware()...)
		return nil
	}
}
