package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// skillResourceCap bounds a single resource read.
const skillResourceCap = 64 * 1024

// skillListMax bounds the file listing returned by a bare `skill` call.
const skillListMax = 200

// fixedCatalog serves one catalog to every call.
func fixedCatalog(c *skills.Catalog) func(tool.Call) *skills.Catalog {
	return func(tool.Call) *skills.Catalog { return c }
}

// newSkillTool is the read_only skill tool of SkillsCapability (also
// registered with the engine when Config.Skills is set). Without `resource` it returns the SKILL.md
// body, the skill digest and a directory listing; with `resource` it
// reads one file inside the skill directory (symlink-escape checked).
// Every successful load emits a persisted skill.loaded event.
func newSkillTool(catalogFor func(tool.Call) *skills.Catalog) tool.Tool {
	return tool.Func(tool.Spec{
		Name: "skill", Version: "1",
		Effect:     tool.EffectReadOnly,
		Idempotent: true,
		Description: "Load a skill's instructions by name. Without " +
			"resource, returns SKILL.md, the skill digest and a file " +
			"listing; with resource, reads one file inside the skill " +
			"directory. Loading a skill only informs you — running " +
			"anything it contains still goes through bash, policy and " +
			"the sandbox.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"name":{"type":"string"},
				"resource":{"type":"string"}
			},
			"required":["name"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Name     string `json:"name"`
			Resource string `json:"resource"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		cat := catalogFor(c)
		var sk skills.Skill
		ok := false
		if cat != nil {
			sk, ok = cat.Get(a.Name)
		}
		if !ok {
			return tool.TextResult(fmt.Sprintf("unknown skill %q", a.Name), true), nil
		}
		var out string
		if a.Resource == "" {
			var err error
			out, err = skillBody(sk)
			if err != nil {
				return tool.TextResult(err.Error(), true), nil
			}
		} else {
			var err error
			out, err = skillResource(sk, a.Resource)
			if err != nil {
				return tool.TextResult(err.Error(), true), nil
			}
		}
		if c.Emit != nil {
			c.Emit(schema.EventSkillLoaded, skillLoadedData{
				Name: sk.Name, SHA256: sk.Digest})
		}
		return tool.TextResult(out, false), nil
	})
}

// skillBody renders SKILL.md plus digest and a relative file listing.
func skillBody(sk skills.Skill) (string, error) {
	body, err := sk.Body()
	if err != nil {
		return "", fmt.Errorf("read SKILL.md: %w", err)
	}
	var b strings.Builder
	b.WriteString(body)
	if !strings.HasSuffix(body, "\n") {
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "\nskill: %s\nsha256: %s\n\nfiles:\n", sk.Name, sk.Digest)
	var files []string
	if sk.FS != nil {
		_ = fs.WalkDir(sk.FS, sk.Dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || len(files) >= skillListMax {
				return nil
			}
			files = append(files, strings.TrimPrefix(p, sk.Dir+"/"))
			return nil
		})
		sort.Strings(files)
		for _, f := range files {
			b.WriteString(f + "\n")
		}
		return b.String(), nil
	}
	_ = filepath.WalkDir(sk.Dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || len(files) >= skillListMax {
			return nil
		}
		if rel, err := filepath.Rel(sk.Dir, p); err == nil {
			files = append(files, rel)
		}
		return nil
	})
	sort.Strings(files)
	for _, f := range files {
		b.WriteString(f + "\n")
	}
	return b.String(), nil
}

// skillResource reads one file inside the skill directory; symlink
// resolution must keep the path inside Dir.
func skillResource(sk skills.Skill, rel string) (string, error) {
	if sk.FS != nil {
		p := path.Join(sk.Dir, path.Clean("/" + filepath.ToSlash(rel))[1:])
		if !fs.ValidPath(p) || (p != sk.Dir && !strings.HasPrefix(p, sk.Dir+"/")) {
			return "", fmt.Errorf("resource %q escapes skill directory", rel)
		}
		data, err := fs.ReadFile(sk.FS, p)
		if err != nil {
			return "", fmt.Errorf("read resource: %w", err)
		}
		if len(data) > skillResourceCap {
			return string(data[:skillResourceCap]) + "\n[... truncated at 64 KiB]", nil
		}
		return string(data), nil
	}
	base, err := filepath.EvalSymlinks(sk.Dir)
	if err != nil {
		return "", fmt.Errorf("resolve skill dir: %w", err)
	}
	target := filepath.Join(base, filepath.Clean(rel))
	// Lexical containment first so `../x` reports an escape even when the
	// target does not exist.
	if target != base && !strings.HasPrefix(target, base+string(filepath.Separator)) {
		return "", fmt.Errorf("resource %q escapes skill directory", rel)
	}
	resolved, err := filepath.EvalSymlinks(target)
	if err != nil {
		return "", fmt.Errorf("read resource: %w", err)
	}
	if resolved != base && !strings.HasPrefix(resolved, base+string(filepath.Separator)) {
		return "", fmt.Errorf("resource %q escapes skill directory", rel)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("resource %q is a directory", rel)
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return "", err
	}
	if len(data) > skillResourceCap {
		return string(data[:skillResourceCap]) + "\n[... truncated at 64 KiB]", nil
	}
	return string(data), nil
}
