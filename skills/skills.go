// Package skills discovers progressively-loaded skills: directories of
// SKILL.md files, scanned at engine start and re-scanned by Watch (hosts
// swap the engine's catalog with Engine.SetSkills).
//
// A skill's text may steer the model only; running anything it ships
// still goes through bash, policy and the sandbox.
package skills

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/threads3/threads3/internal/frontmatter"
)

// Skill is one catalog entry.
type Skill struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	// IncludeTools lists tool names or globs (e.g. "mcp__linear__*") that
	// stay withheld from the model until this skill is loaded (Deep Agents
	// progressive tool disclosure).
	IncludeTools []string `json:"include_tools,omitempty"`
	// Agents (frontmatter `agents: a, b`) restricts the skill to the
	// agents with these definition names; empty = every agent.
	Agents []string `json:"agents,omitempty"`
	// Dir is the skill directory (parent of SKILL.md): a host path, or a
	// slash path inside FS when the skill comes from a file system.
	Dir string `json:"dir"`
	// FS, when set, holds the skill (LoadFS — e.g. a shared store);
	// otherwise Dir is on the local disk.
	FS fs.FS `json:"-"`
	// Digest is the hex sha256 of the SKILL.md file.
	Digest string `json:"digest"`
}

// Catalog is the fixed skill set an engine serves; duplicate skill names
// keep the first directory's occurrence and record a warning.
type Catalog struct {
	Skills   []Skill  `json:"skills"`
	Warnings []string `json:"warnings,omitempty"`
	byName   map[string]Skill
}

// Load scans each dir for dir/*/SKILL.md entries (each dir's entries in
// sorted order). Unreadable or malformed skills produce warnings, not
// errors — a missing dir is silently skipped.
func Load(dirs ...string) *Catalog {
	c := &Catalog{byName: map[string]Skill{}}
	for _, dir := range dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, en := range ents {
			if !en.IsDir() {
				continue
			}
			sdir := filepath.Join(dir, en.Name())
			data, err := os.ReadFile(filepath.Join(sdir, "SKILL.md"))
			if err != nil {
				continue
			}
			sk := parseSkill(en.Name(), sdir, data)
			if _, dup := c.byName[sk.Name]; dup {
				c.Warnings = append(c.Warnings,
					fmt.Sprintf("skill %q in %s ignored: already defined", sk.Name, sdir))
				continue
			}
			c.byName[sk.Name] = sk
			c.Skills = append(c.Skills, sk)
		}
	}
	sort.Slice(c.Skills, func(i, j int) bool { return c.Skills[i].Name < c.Skills[j].Name })
	return c
}

// Filter returns the catalog restricted to skills whose name matches one
// of patterns (exact names or path.Match globs); no patterns = c itself.
func (c *Catalog) Filter(patterns []string) *Catalog {
	if c == nil || len(patterns) == 0 {
		return c
	}
	out := &Catalog{byName: map[string]Skill{}}
	for _, sk := range c.Skills {
		for _, p := range patterns {
			if ok, _ := path.Match(p, sk.Name); ok || p == sk.Name {
				out.Skills = append(out.Skills, sk)
				out.byName[sk.Name] = sk
				break
			}
		}
	}
	return out
}

// Fingerprint identifies the catalog's content (names, digests, dirs):
// equal fingerprints mean nothing to reload.
func (c *Catalog) Fingerprint() string {
	if c == nil {
		return ""
	}
	h := sha256.New()
	for _, sk := range c.Skills {
		fmt.Fprintf(h, "%s\x00%s\x00%s\n", sk.Name, sk.Digest, sk.Dir)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// LoadFS scans fsys for */SKILL.md entries at its root — skills kept
// outside the local disk (a database, a shared store). Malformed ones
// are skipped like in Load.
func LoadFS(fsys fs.FS) *Catalog {
	c := &Catalog{byName: map[string]Skill{}}
	ents, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return c
	}
	for _, en := range ents {
		if !en.IsDir() {
			continue
		}
		data, err := fs.ReadFile(fsys, path.Join(en.Name(), "SKILL.md"))
		if err != nil {
			continue
		}
		sk := parseSkill(en.Name(), en.Name(), data)
		sk.FS = fsys
		if _, dup := c.byName[sk.Name]; dup {
			c.Warnings = append(c.Warnings, fmt.Sprintf("skill %q in %s ignored: already defined", sk.Name, en.Name()))
			continue
		}
		c.byName[sk.Name] = sk
		c.Skills = append(c.Skills, sk)
	}
	sort.Slice(c.Skills, func(i, j int) bool { return c.Skills[i].Name < c.Skills[j].Name })
	return c
}

// LoadSkillFS loads one skill whose SKILL.md is at the root of fsys.
// The name is the catalog name used when the frontmatter does not override
// it; unlike LoadFS, fsys is the skill directory itself, so a confined
// filesystem also confines every resource the skill tool reads.
func LoadSkillFS(name string, fsys fs.FS) *Catalog {
	c := &Catalog{byName: map[string]Skill{}}
	data, err := fs.ReadFile(fsys, "SKILL.md")
	if err != nil {
		return c
	}
	sk := parseSkill(name, ".", data)
	sk.FS = fsys
	c.byName[sk.Name] = sk
	c.Skills = append(c.Skills, sk)
	return c
}

// Merge combines catalogs; a name keeps its first catalog's skill.
func Merge(cats ...*Catalog) *Catalog {
	out := &Catalog{byName: map[string]Skill{}}
	for _, c := range cats {
		if c == nil {
			continue
		}
		out.Warnings = append(out.Warnings, c.Warnings...)
		for _, sk := range c.Skills {
			if _, dup := out.byName[sk.Name]; dup {
				out.Warnings = append(out.Warnings, fmt.Sprintf("skill %q in %s ignored: already defined", sk.Name, sk.Dir))
				continue
			}
			out.byName[sk.Name] = sk
			out.Skills = append(out.Skills, sk)
		}
	}
	sort.Slice(out.Skills, func(i, j int) bool { return out.Skills[i].Name < out.Skills[j].Name })
	return out
}

// Get returns a skill by name.
func (c *Catalog) Get(name string) (Skill, bool) {
	if c == nil {
		return Skill{}, false
	}
	sk, ok := c.byName[name]
	return sk, ok
}

// parseSkill reads the "---" frontmatter for single-line name: and
// description: keys; other keys are ignored. A missing name falls back
// to the directory name.
func parseSkill(dirname, dir string, data []byte) Skill {
	sk := Skill{Name: dirname, Dir: dir}
	sum := sha256.Sum256(data)
	sk.Digest = hex.EncodeToString(sum[:])
	fm, _ := frontmatter.Split(string(data))
	for _, line := range strings.Split(fm, "\n") {
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		val = strings.TrimSpace(val)
		switch strings.TrimSpace(key) {
		case "name":
			if val != "" {
				sk.Name = val
			}
		case "description":
			sk.Description = val
		case "include_tools", "allowed_tools":
			sk.IncludeTools = append(sk.IncludeTools, listValue(val)...)
		case "agents":
			sk.Agents = append(sk.Agents, listValue(val)...)
		}
	}
	return sk
}

// listValue splits a one-line frontmatter list ("a, b" or "[a, b]").
func listValue(val string) []string {
	return strings.FieldsFunc(val, func(r rune) bool {
		return strings.ContainsRune(", \t[]\"'", r)
	})
}

// For returns the skills an agent named agentName may see: every skill
// without an agents: restriction, plus those that list it.
func (c *Catalog) For(agentName string) *Catalog {
	if c == nil {
		return c
	}
	restricted := false
	for _, sk := range c.Skills {
		restricted = restricted || len(sk.Agents) > 0
	}
	if !restricted {
		return c
	}
	out := &Catalog{byName: map[string]Skill{}, Warnings: c.Warnings}
	for _, sk := range c.Skills {
		if len(sk.Agents) == 0 || slices.Contains(sk.Agents, agentName) {
			out.Skills = append(out.Skills, sk)
			out.byName[sk.Name] = sk
		}
	}
	return out
}

// Body returns the full SKILL.md contents (frontmatter included).
func (s Skill) Body() (string, error) {
	if s.FS != nil {
		data, err := fs.ReadFile(s.FS, path.Join(s.Dir, "SKILL.md"))
		return string(data), err
	}
	data, err := os.ReadFile(filepath.Join(s.Dir, "SKILL.md"))
	return string(data), err
}

// ResolveDisclosed evaluates progressive tool disclosure for toolName:
// gated is true when at least one skill in the catalog claims toolName via
// include_tools; disclosed is true when at least one claiming skill is in
// loadedSkills. Tools claimed by no skill are neither gated nor disclosed.
func (c *Catalog) ResolveDisclosed(toolName string, loadedSkills map[string]bool) (gated, disclosed bool) {
	if c == nil {
		return false, false
	}
	for _, sk := range c.Skills {
		for _, pat := range sk.IncludeTools {
			if ok, _ := path.Match(pat, toolName); ok || pat == toolName {
				gated = true
				if loadedSkills[sk.Name] {
					disclosed = true
				}
			}
		}
	}
	return gated, disclosed
}
