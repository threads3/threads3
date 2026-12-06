package skills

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

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ToolName is the name of the skill tool.
const ToolName = "skill"

// resourceCap bounds a single resource read.
const resourceCap = 64 * 1024

// listMax bounds the file listing returned by a bare skill call.
const listMax = 200

// LoadedEvent is the skill.loaded event payload.
type LoadedEvent struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type toolIn struct {
	Name     string `json:"name"`
	Resource string `json:"resource,omitempty"`
}

// Tool is the read-only skill tool (the engine's and deep's): without
// resource it returns SKILL.md, the skill digest and a file listing; with
// resource it reads one file inside the skill directory (symlink escapes
// refused). catalog resolves the caller's catalog; every successful load
// emits a skill.loaded event when the call can emit.
func Tool(catalog func(ctx context.Context, c tool.Call) *Catalog) tool.Tool {
	return tool.Func(tool.Spec{
		Name: ToolName, Version: "1",
		Effect:     tool.EffectReadOnly,
		Idempotent: true,
		Description: "Load a skill's instructions by name. Without " +
			"resource, returns SKILL.md, the skill digest and a file " +
			"listing; with resource, reads one file inside the skill " +
			"directory. Loading a skill only informs you — running " +
			"anything it contains still goes through the normal tools, " +
			"policy and the sandbox.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"name":{"type":"string","description":"skill name"},
				"resource":{"type":"string","description":"a file inside the skill directory (relative path)"}
			},
			"required":["name"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a toolIn
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		sk, ok := catalog(ctx, c).Get(a.Name)
		if !ok {
			return tool.TextResult(fmt.Sprintf("unknown skill %q", a.Name), true), nil
		}
		var out string
		var err error
		if a.Resource == "" {
			out, err = body(sk)
		} else {
			out, err = resource(sk, a.Resource)
		}
		if err != nil {
			return tool.TextResult(err.Error(), true), nil
		}
		if c.Emit != nil {
			c.Emit(schema.EventSkillLoaded, LoadedEvent{Name: sk.Name, SHA256: sk.Digest})
		}
		return tool.TextResult(out, false), nil
	})
}

// Prompt is the system prompt section listing cat ("" when empty).
func Prompt(cat *Catalog) string {
	if cat == nil || len(cat.Skills) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Skills\n\nCall the `skill` tool to load a skill's full instructions before doing work it covers:\n")
	for _, sk := range cat.Skills {
		desc := sk.Description
		if desc == "" {
			desc = "(no description)"
		}
		fmt.Fprintf(&b, "\n- %s — %s", sk.Name, desc)
	}
	return b.String()
}

// Loaded names the skills whose instructions were loaded in msgs: a skill
// call without resource that has a non-error result.
func Loaded(msgs []schema.Message) map[string]bool {
	calls := map[string]string{} // call id → skill
	out := map[string]bool{}
	for _, m := range msgs {
		for _, b := range m.Content {
			switch {
			case b.Type == schema.BlockToolUse && b.ToolName == ToolName && b.ToolCallID != "":
				var in toolIn
				if json.Unmarshal(b.Input, &in) == nil && in.Name != "" && in.Resource == "" {
					calls[b.ToolCallID] = in.Name
				}
			case b.Type == schema.BlockToolResult && !b.IsError && calls[b.ToolCallID] != "":
				out[calls[b.ToolCallID]] = true
			}
		}
	}
	return out
}

// body renders SKILL.md plus digest and a relative file listing.
func body(sk Skill) (string, error) {
	text, err := sk.Body()
	if err != nil {
		return "", fmt.Errorf("read SKILL.md: %w", err)
	}
	var b strings.Builder
	b.WriteString(text)
	if !strings.HasSuffix(text, "\n") {
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "\nskill: %s\nsha256: %s\n\nfiles:\n", sk.Name, sk.Digest)
	var files []string
	if sk.FS != nil {
		prefix := sk.Dir + "/"
		if sk.Dir == "." {
			prefix = ""
		}
		_ = fs.WalkDir(sk.FS, sk.Dir, func(p string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && len(files) < listMax {
				files = append(files, strings.TrimPrefix(p, prefix))
			}
			return nil
		})
	} else {
		_ = filepath.WalkDir(sk.Dir, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || len(files) >= listMax {
				return nil
			}
			if rel, err := filepath.Rel(sk.Dir, p); err == nil {
				files = append(files, filepath.ToSlash(rel))
			}
			return nil
		})
	}
	sort.Strings(files)
	for _, f := range files {
		b.WriteString(f + "\n")
	}
	return b.String(), nil
}

// resource reads one file inside the skill directory; symlink resolution
// must keep the path inside Dir.
func resource(sk Skill, rel string) (string, error) {
	var data []byte
	if sk.FS != nil {
		clean := path.Clean("/" + filepath.ToSlash(rel))[1:]
		p := clean
		if sk.Dir != "." {
			p = path.Join(sk.Dir, clean)
		}
		if !fs.ValidPath(p) || (sk.Dir != "." && p != sk.Dir && !strings.HasPrefix(p, sk.Dir+"/")) {
			return "", fmt.Errorf("resource %q escapes skill directory", rel)
		}
		var err error
		if data, err = fs.ReadFile(sk.FS, p); err != nil {
			return "", fmt.Errorf("read resource: %w", err)
		}
	} else {
		base, err := filepath.EvalSymlinks(sk.Dir)
		if err != nil {
			return "", fmt.Errorf("resolve skill dir: %w", err)
		}
		inside := func(p string) bool { return p == base || strings.HasPrefix(p, base+string(filepath.Separator)) }
		// lexical containment first so ../x reports an escape even when
		// the target does not exist
		target := filepath.Join(base, filepath.Clean(rel))
		if !inside(target) {
			return "", fmt.Errorf("resource %q escapes skill directory", rel)
		}
		resolved, err := filepath.EvalSymlinks(target)
		if err != nil {
			return "", fmt.Errorf("read resource: %w", err)
		}
		if !inside(resolved) {
			return "", fmt.Errorf("resource %q escapes skill directory", rel)
		}
		if info, err := os.Stat(resolved); err != nil {
			return "", err
		} else if info.IsDir() {
			return "", fmt.Errorf("resource %q is a directory", rel)
		}
		if data, err = os.ReadFile(resolved); err != nil {
			return "", err
		}
	}
	if len(data) > resourceCap {
		return string(data[:resourceCap]) + "\n[... truncated at 64 KiB]", nil
	}
	return string(data), nil
}
