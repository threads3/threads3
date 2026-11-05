package coding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"sync"

	"github.com/threads3/framework/tool"
)

// Backend stores files outside the workspace for the file tools (design 21
// T3, compare Deep Agents' backends): read_file, write_file, edit_file,
// list_dir, glob and grep address it through a Mount prefix; bash never
// sees it. Names are slash-separated and relative to the mount ("a/b.md").
// The Call identifies the namespace (Scope, TaskID, Agent, RunID).
type Backend interface {
	// Read returns a file's bytes; fs.ErrNotExist when it does not exist.
	Read(ctx context.Context, c tool.Call, name string) ([]byte, error)
	// Update replaces a file with fn's result atomically (fn may run
	// more than once when a concurrent writer wins; exists=false for a
	// new file). An error from fn aborts without writing.
	Update(ctx context.Context, c tool.Call, name string, fn func(old []byte, exists bool) ([]byte, error)) error
	// List returns every file whose name starts with prefix ("" = all),
	// recursively, any order.
	List(ctx context.Context, c tool.Call, prefix string) ([]File, error)
}

// File is one backend file.
type File struct {
	Name string
	Size int64
}

// Mount routes absolute paths under Prefix (e.g. "/task/") to Backend.
type Mount struct {
	Prefix  string
	Backend Backend
}

type mounts []Mount

// match returns the mount an absolute path falls under and the name
// inside it ("" for the mount root). Relative paths stay in the workspace.
func (ms mounts) match(p string) (*Mount, string, bool) {
	p = strings.TrimSpace(p)
	if !strings.HasPrefix(p, "/") {
		return nil, "", false
	}
	clean := path.Clean(p)
	for i := range ms {
		root := strings.TrimSuffix(ms[i].Prefix, "/")
		switch {
		case clean == root:
			return &ms[i], "", true
		case strings.HasPrefix(clean, root+"/"):
			return &ms[i], strings.TrimPrefix(clean, root+"/"), true
		}
	}
	return nil, "", false
}

// runsLocally implements tool.LocalRouter for the file tools: a mounted
// path is served by the engine even in a remote environment.
func (ms mounts) runsLocally(input json.RawMessage) bool {
	if len(ms) == 0 {
		return false
	}
	var in struct{ Path string }
	_ = json.Unmarshal(input, &in)
	_, _, ok := ms.match(in.Path)
	return ok
}

// ToolsWith returns the coding tool set with file mounts (see Backend).
// Prefixes must be absolute ("/task/"); a mount shadows the same host path.
func ToolsWith(ms ...Mount) []tool.Tool {
	m := mounts(ms)
	return []tool.Tool{
		readFile{m}, writeFile{m}, editFile{m}, listDir{m},
		globTool{m}, grepTool{m}, bashTool{}, todoWrite{},
	}
}

func (t readFile) RunsLocally(in json.RawMessage) bool  { return t.m.runsLocally(in) }
func (t writeFile) RunsLocally(in json.RawMessage) bool { return t.m.runsLocally(in) }
func (t editFile) RunsLocally(in json.RawMessage) bool  { return t.m.runsLocally(in) }
func (t listDir) RunsLocally(in json.RawMessage) bool   { return t.m.runsLocally(in) }
func (t globTool) RunsLocally(in json.RawMessage) bool  { return t.m.runsLocally(in) }
func (t grepTool) RunsLocally(in json.RawMessage) bool  { return t.m.runsLocally(in) }

// spec tells the model about the mounts (unchanged without any).
func (ms mounts) spec(s tool.Spec) tool.Spec {
	if len(ms) == 0 {
		return s
	}
	ps := make([]string, len(ms))
	for i, m := range ms {
		ps[i] = strings.TrimSuffix(m.Prefix, "/") + "/"
	}
	s.Description += " Absolute paths under " + strings.Join(ps, ", ") +
		" are virtual files kept outside the workspace (not visible to bash)."
	return s
}

func vpath(m *Mount, name string) string { return strings.TrimSuffix(m.Prefix, "/") + "/" + name }

func needName(p, name string) error {
	if name == "" {
		return fmt.Errorf("%s is a directory; give a file path", p)
	}
	return nil
}

func vRead(ctx context.Context, c tool.Call, m *Mount, p, name string, a readArgs) tool.Result {
	if err := needName(p, name); err != nil {
		return errf("%v", err)
	}
	data, err := m.Backend.Read(ctx, c, name)
	if errors.Is(err, fs.ErrNotExist) {
		return errf("read %s: no such file", p)
	}
	if err != nil {
		return errf("read %s: %v", p, err)
	}
	return FormatRead(data, p, a.Offset, a.Limit)
}

func vWrite(ctx context.Context, c tool.Call, m *Mount, p, name, content string) tool.Result {
	if err := needName(p, name); err != nil {
		return errf("%v", err)
	}
	if err := m.Backend.Update(ctx, c, name, func([]byte, bool) ([]byte, error) { return []byte(content), nil }); err != nil {
		return errf("write %s: %v", p, err)
	}
	return text(fmt.Sprintf("wrote %s (%d bytes)", p, len(content)))
}

// editFailed carries edit_file's own error result through Backend.Update.
type editFailed struct{ r tool.Result }

func (e editFailed) Error() string { return "edit failed" }

func vEdit(ctx context.Context, c tool.Call, m *Mount, p, name string, a editArgs) tool.Result {
	if err := needName(p, name); err != nil {
		return errf("%v", err)
	}
	n := 0
	err := m.Backend.Update(ctx, c, name, func(old []byte, exists bool) ([]byte, error) {
		if !exists {
			return nil, fmt.Errorf("no such file")
		}
		out, k, bad := ApplyEdit(old, p, a.OldString, a.NewString, a.ReplaceAll)
		if bad != nil {
			return nil, editFailed{*bad}
		}
		n = k
		return out, nil
	})
	var ef editFailed
	switch {
	case errors.As(err, &ef):
		return ef.r
	case err != nil:
		return errf("edit %s: %v", p, err)
	}
	return text(fmt.Sprintf("edited %s (%d replacement(s))", p, n))
}

// dirPrefix turns a mount-relative directory into a List prefix.
func dirPrefix(name string) string {
	if name == "" || strings.HasSuffix(name, "/") {
		return name
	}
	return name + "/"
}

func vList(ctx context.Context, c tool.Call, m *Mount, p, name string) tool.Result {
	dir := dirPrefix(name)
	files, err := m.Backend.List(ctx, c, dir)
	if err != nil {
		return errf("read dir: %v", err)
	}
	dirs := map[string]bool{}
	var ds, fl []string
	for _, f := range files {
		rest := strings.TrimPrefix(f.Name, dir)
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			if d := rest[:i+1]; !dirs[d] {
				dirs[d] = true
				ds = append(ds, d)
			}
			continue
		}
		fl = append(fl, fmt.Sprintf("%s\t%d", rest, f.Size))
	}
	if len(files) == 0 && name != "" {
		return errf("read dir: %s: no such directory", p)
	}
	sort.Strings(ds)
	sort.Strings(fl)
	return text(strings.Join(append(ds, fl...), "\n") + "\n")
}

func vGlob(ctx context.Context, c tool.Call, m *Mount, name, pattern string) tool.Result {
	dir := dirPrefix(name)
	files, err := m.Backend.List(ctx, c, dir)
	if err != nil {
		return errf("glob: %v", err)
	}
	var out []string
	for _, f := range files {
		if MatchGlob(pattern, strings.TrimPrefix(f.Name, dir)) {
			out = append(out, vpath(m, f.Name))
		}
	}
	if len(out) == 0 {
		return text("(no matches)\n")
	}
	sort.Strings(out)
	return text(strings.Join(out, "\n") + "\n")
}

func vGrep(ctx context.Context, c tool.Call, m *Mount, name string, a grepArgs) tool.Result {
	re, err := compileGrep(a.Pattern)
	if err != nil {
		return errf("bad pattern: %v", err)
	}
	files, err := m.Backend.List(ctx, c, dirPrefix(name))
	if err != nil {
		return errf("walk: %v", err)
	}
	if name != "" && len(files) == 0 { // a single file
		if _, err := m.Backend.Read(ctx, c, name); err == nil {
			files = []File{{Name: name}}
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	var buf bytes.Buffer
	n := 0
	for _, f := range files {
		if a.Glob != "" {
			if ok, _ := path.Match(a.Glob, path.Base(f.Name)); !ok {
				continue
			}
		}
		data, err := m.Backend.Read(ctx, c, f.Name)
		if err != nil || isBinary(data) {
			continue
		}
		for i, line := range strings.Split(string(data), "\n") {
			if !re.MatchString(line) {
				continue
			}
			if len(line) > 300 {
				line = runeHead(line, 300) + "..."
			}
			fmt.Fprintf(&buf, "%s:%d:%s\n", vpath(m, f.Name), i+1, line)
			if n++; n >= grepMaxResults {
				fmt.Fprintf(&buf, "... [truncated at %d results]\n", grepMaxResults)
				return text(buf.String())
			}
		}
	}
	if n == 0 {
		return text("(no matches)\n")
	}
	return text(buf.String())
}

// MemoryBackend is an in-process Backend keyed by a namespace function
// (e.g. one per task); for tests and single-process hosts — contents are
// lost on restart.
type MemoryBackend struct {
	// Namespace picks the file space of a call; nil = one shared space.
	Namespace func(tool.Call) string
	mu        sync.Mutex
	spaces    map[string]map[string][]byte
}

func (b *MemoryBackend) space(c tool.Call) map[string][]byte {
	ns := ""
	if b.Namespace != nil {
		ns = b.Namespace(c)
	}
	if b.spaces == nil {
		b.spaces = map[string]map[string][]byte{}
	}
	if b.spaces[ns] == nil {
		b.spaces[ns] = map[string][]byte{}
	}
	return b.spaces[ns]
}

func (b *MemoryBackend) Read(_ context.Context, c tool.Call, name string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.space(c)[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return bytes.Clone(v), nil
}

func (b *MemoryBackend) Update(_ context.Context, c tool.Call, name string, fn func([]byte, bool) ([]byte, error)) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	sp := b.space(c)
	old, ok := sp[name]
	v, err := fn(bytes.Clone(old), ok)
	if err != nil {
		return err
	}
	sp[name] = bytes.Clone(v)
	return nil
}

func (b *MemoryBackend) List(_ context.Context, c tool.Call, prefix string) ([]File, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []File
	for k, v := range b.space(c) {
		if strings.HasPrefix(k, prefix) {
			out = append(out, File{Name: k, Size: int64(len(v))})
		}
	}
	return out, nil
}
