// Package agents loads user-defined sub-agents: <dir>/<name>.md files
// with frontmatter — like Claude Code's .claude/agents/*.md.
//
//	---
//	description: use for reviewing diffs before committing
//	model: fast
//	tools: read_file, grep, glob
//	---
//	You are a careful reviewer…
//
// The file's base name is the agent name (lowercase, digits, - and _);
// description is required (it tells the parent when to delegate). tools
// and model are optional: an agent without tools inherits the parent's
// set (minus task), without a model it inherits the parent's model.
// A file named general.md replaces the built-in general-purpose agent.
package agents

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/frontmatter"
)

// Agent is one parsed <name>.md file.
type Agent struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Model       string   `json:"model,omitempty"`
	Tools       []string `json:"tools,omitempty"`
	Prompt      string   `json:"-"`
	Path        string   `json:"path"`
}

var nameOK = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// Load reads every valid *.md in dirs (missing dirs are skipped). Later
// directories win on a name conflict — pass the user dir first, then the
// project dir. Invalid files (bad name, missing description) are skipped.
func Load(dirs ...string) []Agent {
	byName := map[string]Agent{}
	var order []string
	for _, dir := range dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, ent := range ents {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".md") {
				continue
			}
			name := strings.TrimSuffix(ent.Name(), ".md")
			if !nameOK.MatchString(name) {
				continue
			}
			p := filepath.Join(dir, ent.Name())
			data, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			fm, body := frontmatter.Split(string(data))
			desc := frontmatter.Field(fm, "description")
			if strings.TrimSpace(desc) == "" || strings.TrimSpace(body) == "" {
				continue
			}
			a := Agent{Name: name, Description: strings.TrimSpace(desc),
				Model:  strings.TrimSpace(frontmatter.Field(fm, "model")),
				Prompt: strings.TrimSpace(body), Path: p}
			for _, t := range strings.Split(frontmatter.Field(fm, "tools"), ",") {
				if t = strings.TrimSpace(t); t != "" {
					a.Tools = append(a.Tools, t)
				}
			}
			if _, seen := byName[name]; !seen {
				order = append(order, name)
			}
			byName[name] = a
		}
	}
	sort.Strings(order)
	out := make([]Agent, 0, len(order))
	for _, n := range order {
		out = append(out, byName[n])
	}
	return out
}

// Definition is the agent.Definition a file describes (tools/model unset
// fall back to the parent at spawn time).
func DefinitionOf(a Agent) agent.Definition {
	return agent.Definition{Name: a.Name, Instructions: a.Prompt,
		Tools: a.Tools, Model: a.Model}
}
