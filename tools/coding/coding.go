// Package coding implements the built-in coding tool set: read_file,
// write_file, edit_file, list_dir, glob, grep, bash and todo_write.
package coding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Tools returns the full built-in coding tool set.
func Tools() []tool.Tool { return ToolsWith() }

// resolvePath maps a model-supplied path onto the workspace: it is joined
// with workdir, cleaned and resolved through symlinks; anything escaping
// the workspace is rejected.
func resolvePath(workdir, p string) (string, error) {
	if p == "" {
		return "", fmt.Errorf("empty path")
	}
	clean := filepath.Clean(p)
	var full string
	if filepath.IsAbs(clean) {
		full = clean
	} else {
		full = filepath.Join(workdir, clean)
	}
	full = filepath.Clean(full)

	// Resolve symlinks on the deepest existing ancestor, then walk down.
	resolved, err := evalDeep(full)
	if err != nil {
		return "", err
	}
	root, err := evalDeep(workdir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace", p)
	}
	return resolved, nil
}

// evalDeep resolves symlinks on the deepest existing ancestor of p and
// rejoins the tail.
func evalDeep(p string) (string, error) {
	cur := p
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("no existing ancestor for %q", p)
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
	resolved, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", err
	}
	return filepath.Join(append([]string{resolved}, tail...)...), nil
}

// arg decodes a call input.
func arg[T any](c tool.Call) (T, error) {
	var v T
	err := json.Unmarshal(c.Input, &v)
	return v, err
}

func text(s string) tool.Result { return tool.TextResult(s, false) }
func errf(format string, a ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, a...), true)
}

const (
	readDefaultLimit = 2000
	lineMax          = 2000
	maxOutBytes      = 64 * 1024
)

// --- read_file --------------------------------------------------------------

type readFile struct{ m mounts }

type readArgs struct {
	Path   string `json:"path"`
	Offset int    `json:"offset"` // 1-based start line
	Limit  int    `json:"limit"`
}

func (t readFile) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "read_file", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Read a file with line numbers (cat -n style).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"path":{"type":"string"},
				"offset":{"type":"integer","minimum":1},
				"limit":{"type":"integer","minimum":1}
			},
			"required":["path"],
			"additionalProperties":false
		}`),
	})
}

func (t readFile) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[readArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vRead(ctx, c, m, a.Path, name, a), nil
	}
	p, err := resolveCall(c, a.Path, false)
	if err != nil {
		return errf("%v", err), nil
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return errf("read %s: %v", a.Path, err), nil
	}
	return FormatRead(data, a.Path, a.Offset, a.Limit), nil
}

// maxPDFBytes caps a PDF read_file passes to the model as a document.
const maxPDFBytes = 10 << 20

// FormatRead renders read_file output (cat -n style) — shared with remote
// executors so a sandboxed read looks exactly like a local one.
func FormatRead(data []byte, path string, offset, limit int) tool.Result {
	if mt := detectImageMediaType(path, data); mt != "" {
		if len(data) > 4<<20 {
			return errf("%s is an image larger than 4 MiB (%d bytes)", path, len(data))
		}
		return tool.Result{
			Content: []schema.Block{
				{Type: schema.BlockText, Text: fmt.Sprintf("read image %s (%s, %d bytes)", path, mt, len(data))},
				{Type: schema.BlockImage, MediaType: mt, Data: data},
			},
		}
	}
	if strings.HasPrefix(string(data), "%PDF-") {
		if len(data) > maxPDFBytes {
			return errf("%s is a PDF larger than %d MiB (%d bytes)", path, maxPDFBytes>>20, len(data))
		}
		// models that read PDFs natively get the document; others a note (adapters)
		return tool.Result{Content: []schema.Block{
			{Type: schema.BlockText, Text: fmt.Sprintf("read PDF %s (%d bytes)", path, len(data))},
			{Type: schema.BlockDocument, MediaType: "application/pdf", Data: data, Name: filepath.Base(path)},
		}}
	}
	if isBinary(data) {
		return errf("%s is a binary file", path)
	}
	if offset <= 0 {
		offset = 1
	}
	if limit <= 0 || limit > readDefaultLimit {
		limit = readDefaultLimit
	}
	lines := strings.Split(string(data), "\n")
	if offset > len(lines) {
		return errf("offset %d beyond end of file (%d lines)", offset, len(lines))
	}
	end := offset + limit - 1
	if end > len(lines) {
		end = len(lines)
	}
	var buf bytes.Buffer
	for i := offset; i <= end; i++ {
		line := lines[i-1]
		if len(line) > lineMax {
			line = runeHead(line, lineMax) + "... [truncated]"
		}
		fmt.Fprintf(&buf, "%6d\t%s\n", i, line)
	}
	if end < len(lines) {
		fmt.Fprintf(&buf, "... [%d more lines]\n", len(lines)-end)
	}
	return text(buf.String())
}

func isBinary(data []byte) bool {
	n := len(data)
	if n > 8192 {
		n = 8192
	}
	return bytes.IndexByte(data[:n], 0) >= 0
}

// --- write_file -------------------------------------------------------------

type writeFile struct{ m mounts }

type writeArgs struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

func (t writeFile) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "write_file", Version: "1", Effect: tool.EffectWorkspaceWrite,
		Description: "Write a file atomically, creating parent directories.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"path":{"type":"string"},
				"content":{"type":"string"}
			},
			"required":["path","content"],
			"additionalProperties":false
		}`),
	})
}

func (t writeFile) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[writeArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vWrite(ctx, c, m, a.Path, name, a.Content), nil
	}
	p, err := resolveCall(c, a.Path, true)
	if err != nil {
		return errf("%v", err), nil
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return errf("mkdir: %v", err), nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".threads3-write-*")
	if err != nil {
		return errf("temp: %v", err), nil
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(a.Content); err != nil {
		tmp.Close()
		return errf("write: %v", err), nil
	}
	if err := tmp.Close(); err != nil {
		return errf("close: %v", err), nil
	}
	if err := os.Rename(tmpName, p); err != nil {
		return errf("rename: %v", err), nil
	}
	return text(fmt.Sprintf("wrote %s (%d bytes)", a.Path, len(a.Content))), nil
}

// --- edit_file --------------------------------------------------------------

type editFile struct{ m mounts }

type editArgs struct {
	Path       string `json:"path"`
	OldString  string `json:"old_string"`
	NewString  string `json:"new_string"`
	ReplaceAll bool   `json:"replace_all"`
}

func (t editFile) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "edit_file", Version: "1", Effect: tool.EffectWorkspaceWrite,
		Description: "Replace old_string with new_string; old_string must occur exactly once unless replace_all.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"path":{"type":"string"},
				"old_string":{"type":"string"},
				"new_string":{"type":"string"},
				"replace_all":{"type":"boolean"}
			},
			"required":["path","old_string","new_string"],
			"additionalProperties":false
		}`),
	})
}

func (t editFile) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[editArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vEdit(ctx, c, m, a.Path, name, a), nil
	}
	p, err := resolveCall(c, a.Path, true)
	if err != nil {
		return errf("%v", err), nil
	}
	if a.OldString == "" {
		return errf("old_string must not be empty"), nil
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return errf("read %s: %v", a.Path, err), nil
	}
	out, n, bad := ApplyEdit(data, a.Path, a.OldString, a.NewString, a.ReplaceAll)
	if bad != nil {
		return *bad, nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".threads3-edit-*")
	if err != nil {
		return errf("temp: %v", err), nil
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(out); err != nil {
		tmp.Close()
		return errf("write: %v", err), nil
	}
	if err := tmp.Close(); err != nil {
		return errf("close: %v", err), nil
	}
	if err := os.Rename(tmpName, p); err != nil {
		return errf("rename: %v", err), nil
	}
	return text(fmt.Sprintf("edited %s (%d replacement(s))", a.Path, n)), nil
}

// ApplyEdit performs edit_file's replacement on data: the new content and
// the replacement count, or the error result the tool returns.
func ApplyEdit(data []byte, path, old, repl string, all bool) ([]byte, int, *tool.Result) {
	if old == "" {
		r := errf("old_string must not be empty")
		return nil, 0, &r
	}
	matches := bytes.Count(data, []byte(old))
	if matches == 0 {
		r := errf("old_string not found in %s", path)
		return nil, 0, &r
	}
	if matches > 1 && !all {
		r := errf("old_string occurs %d times in %s; it must be unique (or set replace_all)", matches, path)
		return nil, 0, &r
	}
	if all {
		return bytes.ReplaceAll(data, []byte(old), []byte(repl)), matches, nil
	}
	return bytes.Replace(data, []byte(old), []byte(repl), 1), 1, nil
}

// --- list_dir ---------------------------------------------------------------

type listDir struct{ m mounts }

type listArgs struct {
	Path string `json:"path"`
}

func (t listDir) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "list_dir", Version: "1", Effect: tool.EffectReadOnly,
		Description: "List a directory's entries (dirs first).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{"path":{"type":"string"}},
			"required":["path"],
			"additionalProperties":false
		}`),
	})
}

func (t listDir) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[listArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if a.Path == "" {
		a.Path = "."
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vList(ctx, c, m, a.Path, name), nil
	}
	p, err := resolveCall(c, a.Path, false)
	if err != nil {
		return errf("%v", err), nil
	}
	entries, err := os.ReadDir(p)
	if err != nil {
		return errf("read dir: %v", err), nil
	}
	var dirs, files []string
	hid := newHidden(c)
	for _, en := range entries {
		if hid.deniedEntry(filepath.Join(p, en.Name()), en) {
			continue
		}
		if en.IsDir() {
			dirs = append(dirs, en.Name()+"/")
		} else {
			fi, _ := en.Info()
			files = append(files, fmt.Sprintf("%s\t%d", en.Name(), fi.Size()))
		}
	}
	sort.Strings(dirs)
	sort.Strings(files)
	var buf bytes.Buffer
	for _, d := range dirs {
		buf.WriteString(d + "\n")
	}
	for _, f := range files {
		buf.WriteString(f + "\n")
	}
	return text(buf.String()), nil
}

// --- glob -------------------------------------------------------------------

type globTool struct{ m mounts }

type globArgs struct {
	Pattern string `json:"pattern"`
	Path    string `json:"path"` // base dir, default workdir
}

func (t globTool) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "glob", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Find files matching a glob pattern; supports ** for any depth.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"pattern":{"type":"string"},
				"path":{"type":"string"}
			},
			"required":["pattern"],
			"additionalProperties":false
		}`),
	})
}

func (t globTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[globArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vGlob(ctx, c, m, name, a.Pattern), nil
	}
	base := c.Workdir
	if a.Path != "" {
		p, err := resolveCall(c, a.Path, false)
		if err != nil {
			return errf("%v", err), nil
		}
		base = p
	}
	matches, err := globWalk(base, a.Pattern, newHidden(c))
	if err != nil {
		return errf("glob: %v", err), nil
	}
	var buf bytes.Buffer
	for _, m := range matches {
		rel, _ := filepath.Rel(c.Workdir, m)
		buf.WriteString(rel + "\n")
	}
	if len(matches) == 0 {
		return text("(no matches)\n"), nil
	}
	return text(buf.String()), nil
}

// globWalk matches pattern against paths under base; "**" spans directories.
func globWalk(base, pattern string, hid hidden) ([]string, error) {
	parts := strings.Split(filepath.ToSlash(pattern), "/")
	var out []string
	err := filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if hid.deniedEntry(p, d) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(base, p)
		if err != nil || rel == "." {
			return nil
		}
		if matchGlob(parts, strings.Split(filepath.ToSlash(rel), "/")) && !d.IsDir() {
			out = append(out, p)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}

// matchGlob matches path segments against pattern segments with ** support.
func matchGlob(pat, segs []string) bool {
	if len(pat) == 0 {
		return len(segs) == 0
	}
	if pat[0] == "**" {
		for i := 0; i <= len(segs); i++ {
			if matchGlob(pat[1:], segs[i:]) {
				return true
			}
		}
		return false
	}
	if len(segs) == 0 {
		return false
	}
	ok, err := pathMatch(pat[0], segs[0])
	if err != nil || !ok {
		return false
	}
	return matchGlob(pat[1:], segs[1:])
}

func pathMatch(pat, name string) (bool, error) {
	return filepath.Match(pat, name)
}

// --- grep -------------------------------------------------------------------

type grepTool struct{ m mounts }

type grepArgs struct {
	Pattern string `json:"pattern"`
	Path    string `json:"path"`
	Glob    string `json:"glob"`
}

func (t grepTool) Spec() tool.Spec {
	return t.m.spec(tool.Spec{
		Name: "grep", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Search file contents with a Go regular expression.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"pattern":{"type":"string"},
				"path":{"type":"string"},
				"glob":{"type":"string"}
			},
			"required":["pattern"],
			"additionalProperties":false
		}`),
	})
}

const grepMaxResults = 200

var skipDirs = map[string]bool{".git": true, "node_modules": true, ".threads3": true}

func (t grepTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	a, err := arg[grepArgs](c)
	if err != nil {
		return errf("bad input: %v", err), nil
	}
	if m, name, ok := t.m.match(a.Path); ok {
		return vGrep(ctx, c, m, name, a), nil
	}
	re, err := compileGrep(a.Pattern)
	if err != nil {
		return errf("bad pattern: %v", err), nil
	}
	base := c.Workdir
	if a.Path != "" {
		p, err := resolveCall(c, a.Path, false)
		if err != nil {
			return errf("%v", err), nil
		}
		base = p
	}
	var buf bytes.Buffer
	n := 0
	truncated := false
	hid := newHidden(c)
	walkErr := filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if truncated {
			return filepath.SkipAll
		}
		if hid.deniedEntry(p, d) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if a.Glob != "" {
			ok, _ := filepath.Match(a.Glob, d.Name())
			if !ok {
				return nil
			}
		}
		data, err := os.ReadFile(p)
		if err != nil || isBinary(data) {
			return nil
		}
		rel, _ := filepath.Rel(c.Workdir, p)
		for i, line := range strings.Split(string(data), "\n") {
			if re.MatchString(line) {
				if len(line) > 300 {
					line = runeHead(line, 300) + "..."
				}
				fmt.Fprintf(&buf, "%s:%d:%s\n", rel, i+1, line)
				n++
				if n >= grepMaxResults {
					truncated = true
					return filepath.SkipAll
				}
			}
		}
		return nil
	})
	if walkErr != nil {
		return errf("walk: %v", walkErr), nil
	}
	if truncated {
		buf.WriteString(fmt.Sprintf("... [truncated at %d results]\n", grepMaxResults))
	}
	if n == 0 {
		return text("(no matches)\n"), nil
	}
	return text(buf.String()), nil
}

// MatchGlob reports whether the slash-separated relative path matches the
// glob pattern ("**" spans directories) — glob's matcher, exported for
// remote executors.
func MatchGlob(pattern, rel string) bool {
	return matchGlob(strings.Split(filepath.ToSlash(pattern), "/"), strings.Split(filepath.ToSlash(rel), "/"))
}

func detectImageMediaType(p string, data []byte) string {
	if len(data) < 12 {
		return ""
	}
	ext := strings.ToLower(filepath.Ext(p))
	switch {
	case (ext == ".png" || ext == "") && bytes.HasPrefix(data, []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a}):
		return "image/png"
	case (ext == ".jpg" || ext == ".jpeg" || ext == "") && bytes.HasPrefix(data, []byte{0xff, 0xd8, 0xff}):
		return "image/jpeg"
	case (ext == ".gif" || ext == "") && (bytes.HasPrefix(data, []byte("GIF87a")) || bytes.HasPrefix(data, []byte("GIF89a"))):
		return "image/gif"
	case (ext == ".webp" || ext == "") && bytes.HasPrefix(data, []byte("RIFF")) && string(data[8:12]) == "WEBP":
		return "image/webp"
	}
	return ""
}
