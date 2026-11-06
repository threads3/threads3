package runtime

import "github.com/threads3/framework/agent"

// BindDefinition applies Config.BindDefinition to def for principal (def
// unchanged without one): hosts that act on a definition before
// submitting it (e.g. a knowledge search for the first message) see the
// same binding the run will get.
func (e *Engine) BindDefinition(scope, principal string, def agent.Definition) agent.Definition {
	if e.cfg.BindDefinition == nil {
		return def
	}
	return e.cfg.BindDefinition(scope, principal, def)
}
