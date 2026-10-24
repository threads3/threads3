// Package skills discovers progressively-loaded skills: directories of
// SKILL.md files scanned once at engine start.
//
// A skill's text may steer the model only; running anything it ships
// still goes through bash, policy and the sandbox.
package skills

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Skill is one catalog entry.
type Skill struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	// Dir is the skill directory (parent of SKILL.md).
	Dir string `json:"dir"`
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

// Get returns a skill by name.
func (c *Catalog) Get(name string) (Skill, bool) {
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
	fm := frontmatter(string(data))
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
		}
	}
	return sk
}

// frontmatter returns the text between the first two "---" lines, or ""
// when the file has no frontmatter.
func frontmatter(body string) string {
	if !strings.HasPrefix(body, "---") {
		return ""
	}
	rest := body[3:]
	if strings.HasPrefix(rest, "\r\n") {
		rest = rest[2:]
	} else if strings.HasPrefix(rest, "\n") {
		rest = rest[1:]
	} else {
		return ""
	}
	idx := strings.Index(rest, "\n---")
	if idx < 0 {
		return ""
	}
	return rest[:idx]
}

// Body returns the full SKILL.md contents (frontmatter included).
func (s Skill) Body() (string, error) {
	data, err := os.ReadFile(filepath.Join(s.Dir, "SKILL.md"))
	return string(data), err
}
