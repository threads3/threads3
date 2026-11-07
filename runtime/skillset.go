package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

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
// from the current catalog (empty = all), minus skills restricted to other
// agents (frontmatter agents:).
func (e *Engine) skillsFor(def agent.Definition) *skills.Catalog {
	return e.skillCat.Load().For(def.Name).Filter(def.Skills)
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

var skillNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// skillWriteTool saves a skill through Config.SkillWriter.
func (e *Engine) skillWriteTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "skill_write", Version: "1", Effect: tool.EffectExternalWrite,
		Description: "Save a reusable procedure you worked out as a skill, so later conversations can load it with the skill tool. " +
			"Write it for a future reader: when to use it, then the steps. Updating keeps the same name. Use sparingly — only for procedures worth reusing.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"name":{"type":"string","description":"lowercase letters, digits, - or _ (the skill directory)"},
				"description":{"type":"string","description":"one line: when to use this skill"},
				"instructions":{"type":"string","description":"the SKILL.md body (Markdown steps)"},
				"files":{"type":"object","additionalProperties":{"type":"string"},"description":"optional supporting text files, relative path → content"}
			},
			"required":["name","description","instructions"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Name, Description, Instructions string
			Files                           map[string]string
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if !skillNameRe.MatchString(a.Name) {
			return tool.TextResult("name must be lowercase letters, digits, - or _ (≤64)", true), nil
		}
		desc := strings.ReplaceAll(strings.TrimSpace(a.Description), "\n", " ")
		if desc == "" || strings.TrimSpace(a.Instructions) == "" {
			return tool.TextResult("description and instructions are required", true), nil
		}
		files := map[string]string{}
		for k, v := range a.Files {
			if k != "SKILL.md" {
				files[k] = v
			}
		}
		files["SKILL.md"] = fmt.Sprintf("---\nname: %s\ndescription: %s\n---\n\n%s\n", a.Name, desc, strings.TrimSpace(a.Instructions))
		if err := e.cfg.SkillWriter(ctx, c, a.Name, files); err != nil {
			return tool.TextResult("saving skill failed: "+err.Error(), true), nil
		}
		return tool.TextResult(fmt.Sprintf("skill %q saved (%d file(s)); it is listed in later conversations", a.Name, len(files)), false), nil
	})
}
