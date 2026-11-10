package coding

import (
	"bytes"
	"context"
	"io/fs"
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

// MountsNote is the description sentence naming file mounts ("" without).
func MountsNote(ms []Mount) string {
	if len(ms) == 0 {
		return ""
	}
	ps := make([]string, len(ms))
	for i, m := range ms {
		ps[i] = strings.TrimSuffix(m.Prefix, "/") + "/"
	}
	return " Absolute paths under " + strings.Join(ps, ", ") + " are virtual files kept outside the workspace (not visible to bash)."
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
