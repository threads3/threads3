package runtime

import (
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// SetSkills swaps the engine's skill catalog (a host reloading skills
// without a restart, e.g. skills.Watch). Needs Config.Skills set at New
// (an empty catalog is fine): that is what registers the skill tool.
func (e *Engine) SetSkills(c *skills.Catalog) {
	if c == nil {
		c = &skills.Catalog{}
	}
	e.skillCat.Store(c)
}

// Skills returns the engine's current skill catalog (nil without skills).
func (e *Engine) Skills() *skills.Catalog { return e.skillCat.Load() }

// skillsFor is the catalog a definition sees: Definition.Skills selects
// from the current catalog (empty = all).
func (e *Engine) skillsFor(def agent.Definition) *skills.Catalog {
	return e.skillCat.Load().Filter(def.Skills)
}

// skillsForCall resolves the calling run's definition for the registry
// skill tool.
func (e *Engine) skillsForCall(c tool.Call) *skills.Catalog {
	def, err := e.runDefinition(c.Scope, c.RunID)
	if err != nil {
		return e.skillCat.Load().Filter([]string{"\x00none"}) // unknown run: nothing
	}
	return e.skillsFor(def)
}
