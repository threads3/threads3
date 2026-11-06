package runtime

import (
	"context"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// Kernel capabilities are engine features expressed as ordinary
// middleware — the Deep Agents idea of a harness made of middleware —
// while the engine keeps what must stay trusted (persistence, policy,
// approval, the sandbox). When Config.Skills / Config.Memory is set, the
// engine puts the matching capability at the front of a definition's
// chain if the definition opts in (lists "skill" / a memory_* tool):
//
//	skills  SkillsCapability  the skill tool, the "## Skills" prompt
//	                          section, progressive tool disclosure
//	memory  MemoryCapability  the memory_* tools and the <memories>
//	                          snapshot seeded into a task's first run
//
// A host middleware with the same name replaces the kernel one (leave the
// Config field nil when the replacement brings its own tools, or the
// engine's registered tools keep winning name lookups); Without(name)
// removes it — together with its tools, which are then neither offered
// nor callable. Sub-agents (`task`) stay a kernel primitive: spawning
// child runs is engine work, so the tool is granted per definition.
const (
	CapSkills = "skills"
	CapMemory = "memory"
)

// MiddlewareSeed contributes durable context to a task's first run: the
// blocks are persisted at the start of the first user message (after
// project instructions) when the run is submitted, so later turns and
// recovery read them back instead of recomputing them — the place for
// snapshots of mutable sources such as memories. Errors and panics are
// logged and the seed skipped.
type MiddlewareSeed interface {
	SeedContext(ctx context.Context, def agent.Definition) ([]schema.Block, error)
}

// without is the Without marker.
type without struct{ names []string }

func (w without) Name() string { return "without:" + strings.Join(w.names, ",") }

// Without removes the named middleware — kernel capabilities included —
// from the chain it appears in (it is a marker; it never runs).
func Without(names ...string) Middleware { return without{names} }

// RegisteredTools returns the specs of every tool registered with the
// engine, granted to this definition or not (read-only; for capability
// middleware that discloses tools, like SkillsCapability). Empty outside
// the engine.
func (c *ModelCall) RegisteredTools() []tool.Spec {
	if c.registry == nil {
		return nil
	}
	return c.registry()
}

// ——— skills ———

// SkillsCapability is the kernel skills capability (see CapSkills).
type SkillsCapability struct {
	Catalog *skills.Catalog
}

func (SkillsCapability) Name() string { return CapSkills }

func (SkillsCapability) Placement() Placement { return Placement{Phase: PhaseCapability} }

func (s SkillsCapability) Tools() []tool.Tool {
	return []tool.Tool{newSkillTool(fixedCatalog(s.Catalog))}
}

// SystemPrompt lists the catalog (the definition's skills of the engine's
// current catalog; it changes only when the host reloads skills).
func (s SkillsCapability) SystemPrompt(*ModelCall) string {
	if s.Catalog == nil {
		return ""
	}
	var lines []string
	for _, sk := range s.Catalog.Skills {
		desc := sk.Description
		if desc == "" {
			desc = "(no description)"
		}
		lines = append(lines, sk.Name+" — "+desc)
	}
	if len(lines) == 0 {
		return ""
	}
	return "## Skills\n\n" + strings.Join(lines, "\n") + "\n\nCall the `skill` tool to load a skill's full instructions before using it."
}

// BeforeModel applies progressive disclosure: a tool claimed by a skill's
// include_tools is withheld until one of its skills was loaded in the
// active context, then offered even when the definition does not list it
// (plan mode still offers read-only tools only). Derived from history, so
// a replay discloses alike.
func (s SkillsCapability) BeforeModel(ctx context.Context, c *ModelCall) error {
	if s.Catalog == nil || c.Request == nil {
		return nil
	}
	loaded := loadedSkills(c.History())
	present := map[string]bool{}
	var keep []model.ToolDef
	for _, d := range c.Request.Tools {
		if gated, disclosed := s.Catalog.ResolveDisclosed(d.Name, loaded); gated && !disclosed {
			continue
		}
		keep = append(keep, d)
		present[d.Name] = true
	}
	planOnly := c.Definition.Policy.Mode == policy.ModePlan
	for _, sp := range c.RegisteredTools() {
		if present[sp.Name] || (planOnly && sp.Effect != tool.EffectReadOnly) {
			continue
		}
		if gated, disclosed := s.Catalog.ResolveDisclosed(sp.Name, loaded); gated && disclosed {
			keep = append(keep, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: sp.InputSchema})
			present[sp.Name] = true
		}
	}
	c.Request.Tools = keep
	switch {
	case len(keep) == 0:
		c.Request.ToolChoice = "none"
	case c.Request.ToolChoice == "none":
		c.Request.ToolChoice = ""
	}
	return nil
}

// loadedSkills names the skills whose `skill` result is in the history.
func loadedSkills(h []HistoryMessage) map[string]bool {
	out := map[string]bool{}
	for _, hm := range h {
		for _, b := range hm.Message.Content {
			if b.Type != schema.BlockToolResult {
				continue
			}
			for _, sub := range b.Content {
				for _, line := range strings.Split(sub.Text, "\n") {
					if name, ok := strings.CutPrefix(line, "skill: "); ok {
						out[strings.TrimSpace(name)] = true
					}
				}
			}
		}
	}
	return out
}

// ——— memory ———

// MemoryCapability is the kernel long-term memory capability (see
// CapMemory).
type MemoryCapability struct {
	Store memory.Store
}

func (MemoryCapability) Name() string { return CapMemory }

func (MemoryCapability) Placement() Placement { return Placement{Phase: PhaseCapability} }

func (m MemoryCapability) Tools() []tool.Tool {
	return []tool.Tool{newMemoryWriteTool(m.Store), newMemorySearchTool(m.Store), newMemoryDeleteTool(m.Store)}
}

// SeedContext snapshots the memories into the task's first run (user
// memories of the run's principal, PrincipalOf(ctx)).
func (m MemoryCapability) SeedContext(ctx context.Context, def agent.Definition) ([]schema.Block, error) {
	block, err := memoryBlock(ctx, m.Store, def.Name, PrincipalOf(ctx))
	if err != nil || block == "" {
		return nil, err
	}
	return []schema.Block{{Type: schema.BlockText, Text: block}}, nil
}

// ——— chain assembly ———

// kernelTools lists the tool names each kernel capability owns.
var kernelTools = map[string][]string{
	CapSkills: {"skill"},
	CapMemory: {"memory_write", "memory_search", "memory_delete"},
}

// assembleChain adds def's kernel capabilities in front of the host
// chain and applies Without markers. suppressed names the tools of
// configured kernel capabilities a Without removed for def.
func (e *Engine) assembleChain(def agent.Definition, host []Middleware) (chain []Middleware, suppressed map[string]bool) {
	drop, have := map[string]bool{}, map[string]bool{}
	for _, m := range host {
		if w, ok := m.(without); ok {
			for _, n := range w.names {
				drop[n] = true
			}
			continue
		}
		have[m.Name()] = true
	}
	var caps []Middleware
	addCap := func(cfgSet, optIn bool, m Middleware) {
		if !cfgSet || !optIn {
			return
		}
		if drop[m.Name()] {
			if suppressed == nil {
				suppressed = map[string]bool{}
			}
			for _, t := range kernelTools[m.Name()] {
				suppressed[t] = true
			}
			return
		}
		if !have[m.Name()] {
			caps = append(caps, m)
		}
	}
	addCap(e.cfg.Skills != nil, contains(def.Tools, "skill"), SkillsCapability{Catalog: e.skillsFor(def)})
	addCap(e.cfg.Memory != nil, hasMemoryTool(def.Tools), MemoryCapability{Store: e.cfg.Memory})
	if len(caps) == 0 && len(drop) == 0 {
		return host, nil
	}
	chain = caps
	for _, m := range host {
		if _, ok := m.(without); ok || drop[m.Name()] {
			continue
		}
		chain = append(chain, m)
	}
	return chain, suppressed
}

// seedContext collects the MiddlewareSeed blocks of def's chain.
func (e *Engine) seedContext(ctx context.Context, def agent.Definition) []schema.Block {
	var out []schema.Block
	for _, m := range e.middlewareFor(def) {
		sd, ok := Unwrap(m).(MiddlewareSeed)
		if !ok {
			continue
		}
		var blocks []schema.Block
		if err := protect(func() error {
			var err error
			blocks, err = sd.SeedContext(ctx, def)
			return err
		}); err != nil {
			e.log.Warn("middleware seed failed", "middleware", m.Name(), "err", err)
			continue
		}
		out = append(out, blocks...)
	}
	return out
}
