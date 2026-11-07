package deep

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// Files is the state channel of StateBackend: "/path" → content, merged per
// write (Deep Agents' files state).
var Files = kernel.NewReducedChannel("files", func(old, upd map[string]string) map[string]string {
	out := maps.Clone(old)
	if out == nil {
		out = map[string]string{}
	}
	maps.Copy(out, upd)
	return out
})

// Backend is where the agent's file tools (read_file, write_file,
// edit_file, list_dir, glob, grep) keep files. Paths the model sees are
// virtual and absolute ("/notes/plan.md").
type Backend interface {
	mounts() []coding.Mount
}

type mountsBackend []coding.Mount

func (m mountsBackend) mounts() []coding.Mount { return m }

// StateBackend keeps files in the thread's state (default): they are
// checkpointed with the conversation and private to the thread.
func StateBackend() Backend { return mountsBackend{{Prefix: "/", Backend: stateFiles{}}} }

// FilesystemBackend serves a real directory through os.Root: every path
// resolves inside root (no "..", no symlink escapes).
func FilesystemBackend(root string) Backend {
	return mountsBackend{{Prefix: "/", Backend: &dirFiles{root: root}}}
}

// SharedBackend is an in-process space shared by every thread (Deep
// Agents' StoreBackend without persistence) — e.g. "/memories/".
func SharedBackend() Backend { return mountsBackend{{Prefix: "/", Backend: &coding.MemoryBackend{}}} }

// CompositeBackend routes path prefixes ("/memories/") to other backends,
// everything else to def (Deep Agents' CompositeBackend).
func CompositeBackend(def Backend, routes map[string]Backend) Backend {
	var out mountsBackend
	prefixes := slices.SortedFunc(maps.Keys(routes), func(a, b string) int { return len(b) - len(a) })
	for _, p := range prefixes {
		for _, m := range routes[p].mounts() {
			out = append(out, coding.Mount{Prefix: "/" + strings.Trim(p, "/") + "/", Backend: m.Backend})
		}
	}
	return append(out, def.mounts()...)
}

type stateFiles struct{}

func (stateFiles) files(ctx context.Context) map[string]string {
	s, _ := agentkit.ToolState(ctx)
	return Files.Get(s)
}

func (b stateFiles) Read(ctx context.Context, _ tool.Call, name string) ([]byte, error) {
	v, ok := b.files(ctx)["/"+name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return []byte(v), nil
}

func (b stateFiles) Update(ctx context.Context, _ tool.Call, name string, fn func([]byte, bool) ([]byte, error)) error {
	old, ok := b.files(ctx)["/"+name]
	v, err := fn([]byte(old), ok)
	if err != nil {
		return err
	}
	agentkit.ToolWrites(ctx, Files.Set(map[string]string{"/" + name: string(v)}))
	return nil
}

func (b stateFiles) List(ctx context.Context, _ tool.Call, prefix string) ([]coding.File, error) {
	var out []coding.File
	for k, v := range b.files(ctx) {
		if k = strings.TrimPrefix(k, "/"); strings.HasPrefix(k, prefix) {
			out = append(out, coding.File{Name: k, Size: int64(len(v))})
		}
	}
	return out, nil
}

type dirFiles struct{ root string }

func (b *dirFiles) open() (*os.Root, error) {
	if err := os.MkdirAll(b.root, 0o755); err != nil {
		return nil, err
	}
	return os.OpenRoot(b.root)
}

func (b *dirFiles) Read(_ context.Context, _ tool.Call, name string) ([]byte, error) {
	r, err := b.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return r.ReadFile(name)
}

func (b *dirFiles) Update(_ context.Context, _ tool.Call, name string, fn func([]byte, bool) ([]byte, error)) error {
	r, err := b.open()
	if err != nil {
		return err
	}
	defer r.Close()
	old, err := r.ReadFile(name)
	exists := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	v, err := fn(old, exists)
	if err != nil {
		return err
	}
	if dir := path.Dir(name); dir != "." {
		if err := r.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := name + ".tmp~"
	if err := r.WriteFile(tmp, v, 0o644); err != nil {
		return err
	}
	return r.Rename(tmp, name)
}

func (b *dirFiles) List(_ context.Context, _ tool.Call, prefix string) ([]coding.File, error) {
	r, err := b.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var out []coding.File
	err = fs.WalkDir(r.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasPrefix(p, prefix) {
			return nil
		}
		if info, err := d.Info(); err == nil {
			out = append(out, coding.File{Name: p, Size: info.Size()})
		}
		return nil
	})
	return out, err
}
