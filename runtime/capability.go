package runtime

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// Kernel capabilities are engine features expressed as agentkit
// middleware — the Deep Agents idea of a harness made of middleware —
// while the engine keeps what must stay trusted (persistence, policy,
// approval, the sandbox). When Config.Skills / Config.Memory is set and a
// definition opts in (lists "skill" / a memory_* tool):
//
//	skills  the skill tool, the "## Skills" prompt section, progressive
//	        tool disclosure
//	memory  the memory_* tools and the <memories> snapshot seeded into a
//	        task's first run
//
// A host agentkit middleware with the same name replaces the kernel one;
// Without(name) removes it — together with its tools, which are then
// neither offered nor callable. Sub-agents (`task`) stay a kernel
// primitive.
const (
	CapSkills = "skills"
	CapMemory = "memory"
)

// without is the Without marker.
type without struct{ names []string }

func (w without) Name() string { return "without:" + strings.Join(w.names, ",") }

// Without removes the named kernel capabilities for the runs whose
// agentkit middleware (Config.AgentMiddleware / DefinitionAgentMiddleware)
// include it; it is a marker and never runs.
func Without(names ...string) agentkit.Middleware { return without{names} }

// kernelTools lists the tool names each kernel capability owns.
var kernelTools = map[string][]string{
	CapSkills: {"skill"},
	CapMemory: {"memory_write", "memory_search", "memory_delete"},
}

// capabilities returns def's kernel capability middleware (in front of
// the host middleware), the host middleware without Without markers, and
// the tools of capabilities a Without removed.
func (e *Engine) capabilities(def agent.Definition) (caps, host []agentkit.Middleware, suppressed map[string]bool) {
	drop, have := map[string]bool{}, map[string]bool{}
	for _, m := range e.agentMiddlewareFor(def) {
		if w, ok := m.(without); ok {
			for _, n := range w.names {
				drop[n] = true
			}
			continue
		}
		have[m.Name()] = true
		host = append(host, m)
	}
	enabled := func(name string, on bool) bool {
		if !on {
			return false
		}
		if drop[name] {
			if suppressed == nil {
				suppressed = map[string]bool{}
			}
			for _, t := range kernelTools[name] {
				suppressed[t] = true
			}
			return false
		}
		return !have[name]
	}
	if enabled(CapSkills, e.cfg.Skills != nil && slices.Contains(def.Tools, "skill")) {
		caps = append(caps, skillsCap{e: e, def: def, cat: e.skillsFor(def)})
	}
	// memory: its tools are registered engine tools; the snapshot is seeded
	// at Submit (seedContext)
	enabled(CapMemory, e.cfg.Memory != nil && hasMemoryTool(def.Tools))
	return caps, host, suppressed
}

// memoryEnabled reports whether def's runs get the memory capability.
func (e *Engine) memoryEnabled(def agent.Definition) bool {
	if e.cfg.Memory == nil || !hasMemoryTool(def.Tools) {
		return false
	}
	for _, m := range e.agentMiddlewareFor(def) {
		if w, ok := m.(without); ok && slices.Contains(w.names, CapMemory) {
			return false
		}
		if m.Name() == CapMemory {
			return false
		}
	}
	return true
}

// seedContext is the durable context of a task's first run: the memory
// snapshot (user memories of the run's principal, PrincipalOf(ctx)).
func (e *Engine) seedContext(ctx context.Context, def agent.Definition) []schema.Block {
	if !e.memoryEnabled(def) {
		return nil
	}
	block, err := memoryBlock(ctx, e.cfg.Memory, def.Name, PrincipalOf(ctx))
	if err != nil {
		e.log.Warn("memory seed failed", "err", err)
		return nil
	}
	if block == "" {
		return nil
	}
	return []schema.Block{{Type: schema.BlockText, Source: schema.SourceMemory, Text: block}}
}

// skillsCap is the kernel skills capability.
type skillsCap struct {
	e   *Engine
	def agent.Definition
	cat *skills.Catalog
}

func (skillsCap) Name() string { return CapSkills }

func (skillsCap) Placement() agentkit.Placement {
	return agentkit.Placement{Phase: agentkit.PhaseCapability}
}

// SystemPrompt lists the catalog (the definition's skills of the engine's
// current catalog; it changes only when the host reloads skills).
func (s skillsCap) SystemPrompt(kernel.State) string {
	if s.cat == nil {
		return ""
	}
	var lines []string
	for _, sk := range s.cat.Skills {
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

// WrapModelCall applies progressive disclosure: a tool claimed by a
// skill's include_tools is withheld until one of its skills was loaded in
// the context, then offered even when the definition does not list it
// (plan mode still offers read-only tools only). Derived from history, so
// a replay discloses alike.
func (s skillsCap) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	if s.cat == nil {
		return next(ctx, r)
	}
	loaded := loadedSkills(r.Messages)
	present := map[string]bool{}
	var keep []tool.Tool
	for _, t := range r.Tools {
		n := t.Spec().Name
		if gated, disclosed := s.cat.ResolveDisclosed(n, loaded); gated && !disclosed {
			continue
		}
		keep = append(keep, t)
		present[n] = true
	}
	planOnly := s.def.Policy.Mode == policy.ModePlan
	for _, d := range s.e.tools.Defs() {
		if present[d.Name] {
			continue
		}
		t, ok := s.e.tools.Get(d.Name)
		if !ok || (planOnly && t.Spec().Effect != tool.EffectReadOnly) {
			continue
		}
		if gated, disclosed := s.cat.ResolveDisclosed(d.Name, loaded); gated && disclosed {
			keep = append(keep, engineTool{e: s.e, def: s.def, name: d.Name})
			present[d.Name] = true
		}
	}
	cp := *r
	cp.Tools = keep
	switch {
	case len(keep) == 0:
		cp.ToolChoice = "none"
	case cp.ToolChoice == "none":
		cp.ToolChoice = ""
	}
	return next(ctx, &cp)
}

// loadedSkills names the skills whose primary `skill` tool call succeeded in msgs.
func loadedSkills(msgs []schema.Message) map[string]bool {
	calls := map[string]string{}
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type != schema.BlockToolUse || b.ToolName != "skill" || b.ToolCallID == "" {
				continue
			}
			var in struct {
				Name     string `json:"name"`
				Resource string `json:"resource"`
			}
			if json.Unmarshal(b.Input, &in) == nil && in.Name != "" && in.Resource == "" {
				calls[b.ToolCallID] = in.Name
			}
		}
	}
	if len(calls) == 0 {
		return nil
	}
	out := map[string]bool{}
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && !b.IsError {
				if name, ok := calls[b.ToolCallID]; ok {
					out[name] = true
				}
			}
		}
	}
	return out
}
