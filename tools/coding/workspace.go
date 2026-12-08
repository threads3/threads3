package coding

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tool"
)

// Workspace is the engine's file space as a backend.Backend for the
// unified file tools: each operation resolves against the running call
// (tool.CallFrom) like the coding tools — paths are absolute workdir paths
// (the coding dialect joins relative ones; listings return such paths),
// anything else escapes the workspace; symlinks and ".." cannot leave it,
// and the call's hidden paths (the engine state dir) are refused or left
// out of listings. Without a call in ctx every operation fails.
func Workspace() backend.Backend { return workspace{} }

type workspace struct{}

var errNoCall = errors.New("workspace backend: no tool call in context")

// real maps a virtual path onto the call's workspace.
func (workspace) real(ctx context.Context, p string, write bool) (string, tool.Call, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok || c.Workdir == "" {
		return "", c, errNoCall
	}
	p = backend.Clean(p)
	root := filepath.Clean(c.Workdir)
	full := workspaceHostPath(p, runtime.GOOS == "windows")
	if !insideWorkspace(full, root, runtime.GOOS == "windows") {
		// like the coding tools: an absolute path must lie in the workspace
		return "", c, escapeError(c, root, p)
	}
	r, err := resolveCall(c, full, write)
	return r, c, err
}

func workspaceHostPath(p string, windows bool) string {
	full := filepath.FromSlash(p)
	if windows {
		full = strings.ReplaceAll(p, "/", `\`)
	}
	if windows && len(full) >= 3 && full[0] == 92 && full[2] == ':' && ((full[1] >= 'a' && full[1] <= 'z') || (full[1] >= 'A' && full[1] <= 'Z')) {
		return full[1:]
	}
	return full
}

func insideWorkspace(full, root string, windows bool) bool {
	if windows {
		full, root = strings.ToLower(full), strings.ToLower(root)
	}
	sep := string(filepath.Separator)
	if windows {
		sep = `\`
	}
	return full == root || strings.HasPrefix(full, root+sep)
}

// escapeError refuses a path outside the workspace. When the path read
// as relative names an existing, visible workspace entry — a model
// writing "/src/a.go" for the repository's src/a.go — the error names the
// path to use, so the next call gets it right.
func escapeError(c tool.Call, root, p string) error {
	msg := fmt.Sprintf("path %q escapes workspace (relative paths are resolved against %s)", p, c.Workdir)
	rel := strings.TrimPrefix(p, "/")
	if rel == "" {
		rel = "."
	}
	if r, err := resolveCall(c, filepath.Join(root, filepath.FromSlash(rel)), false); err == nil {
		if _, err := os.Stat(r); err == nil {
			return fmt.Errorf("%s; did you mean %q?", msg, rel)
		}
	}
	return errors.New(msg)
}

// virtual is the backend path of a real one: the workdir-joined path
// (symlinks in the workdir itself kept as configured), so listings name
// files the way callers address them.

func (w workspace) Read(ctx context.Context, p string) ([]byte, error) {
	r, _, err := w.real(ctx, p, false)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(r)
}

// IsDirectory is an exact type probe for atomic patch preparation. Unlike
// List it does not read the containing directory: a writable POSIX directory
// with execute but without read permission can still accept the file.
func (w workspace) IsDirectory(ctx context.Context, p string) (bool, error) {
	r, _, err := w.real(ctx, p, false)
	if err != nil {
		return false, err
	}
	st, err := os.Stat(r)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return st.IsDir(), nil
}

// IsSymlink is an exact final-component probe for atomic patch validation.
// Parent symlinks are still resolved for containment, but the final entry is
// inspected with Lstat because deleting it removes the link rather than the
// target.
func (w workspace) IsSymlink(ctx context.Context, p string) (bool, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok || c.Workdir == "" {
		return false, errNoCall
	}
	p = backend.Clean(p)
	root := filepath.Clean(c.Workdir)
	full := workspaceHostPath(p, runtime.GOOS == "windows")
	if !insideWorkspace(full, root, runtime.GOOS == "windows") {
		return false, escapeError(c, root, p)
	}
	r, err := resolveCallNoFollowFinal(c, full, false)
	if err != nil {
		return false, err
	}
	st, err := os.Lstat(r)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return st.Mode()&os.ModeSymlink != 0, nil
}

func (w workspace) Write(ctx context.Context, p string, data []byte) error {
	r, _, err := w.real(ctx, p, true)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(r), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(r), ".t3-write-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if st, err := os.Stat(r); err == nil {
		_ = os.Chmod(tmp.Name(), st.Mode().Perm())
	}
	return os.Rename(tmp.Name(), r)
}

func (w workspace) Delete(ctx context.Context, p string) error {
	c, ok := tool.CallFrom(ctx)
	if !ok || c.Workdir == "" {
		return errNoCall
	}
	p = backend.Clean(p)
	root := filepath.Clean(c.Workdir)
	full := workspaceHostPath(p, runtime.GOOS == "windows")
	if !insideWorkspace(full, root, runtime.GOOS == "windows") {
		return escapeError(c, root, p)
	}
	r, err := resolveCallNoFollowFinal(c, full, true)
	if err != nil {
		return err
	}
	sameRoot := full == root || runtime.GOOS == "windows" && strings.EqualFold(full, root)
	if sameRoot {
		return errors.New("workspace backend: refusing to delete the workspace root")
	}
	if root, rerr := evalDeep(c.Workdir); rerr == nil && r == root {
		return errors.New("workspace backend: refusing to delete the workspace root")
	}
	return os.RemoveAll(r)
}

func (w workspace) List(ctx context.Context, dir string, recursive bool) ([]backend.FileInfo, error) {
	r, c, err := w.real(ctx, dir, false)
	if err != nil {
		return nil, err
	}
	hid := newHidden(c)
	displayBase := workspaceHostPath(backend.Clean(dir), runtime.GOOS == "windows")
	display := func(host string) string {
		return backend.Clean(filepath.ToSlash(host))
	}
	var out []backend.FileInfo
	if !recursive {
		entries, err := os.ReadDir(r)
		if err != nil {
			return nil, err
		}
		for _, d := range entries {
			p := filepath.Join(r, d.Name())
			if hid.deniedEntry(p, d) {
				continue
			}
			fi := backend.FileInfo{Path: display(filepath.Join(displayBase, d.Name())), IsDir: d.IsDir()}
			if info, err := d.Info(); err == nil {
				fi.Size, fi.ModTime = info.Size(), info.ModTime()
			}
			out = append(out, fi)
		}
		return out, nil
	}
	err = filepath.WalkDir(r, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p == r {
				return err // the searched directory itself
			}
			return nil
		}
		if hid.deniedEntry(p, d) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if p != r && slices.Contains(IgnoredDirs, d.Name()) {
				return filepath.SkipDir // the tools skip them anyway: do not walk dependencies
			}
			return nil
		}
		rel, relErr := filepath.Rel(r, p)
		if relErr != nil {
			return relErr
		}
		fi := backend.FileInfo{Path: display(filepath.Join(displayBase, rel))}
		if info, err := d.Info(); err == nil {
			fi.Size, fi.ModTime = info.Size(), info.ModTime()
		}
		out = append(out, fi)
		return nil
	})
	return out, err
}

var _ backend.Backend = workspace{}

// WorkspaceWith is Workspace with mounts routed by prefix (the file tools'
// ToolsWith mounts: /task/, /results/, …) — the unified file tools then
// see the same file space as the coding tools.
func WorkspaceWith(ms ...Mount) backend.Backend {
	if len(ms) == 0 {
		return Workspace()
	}
	routes := map[string]backend.Backend{}
	for _, m := range ms {
		routes[strings.TrimSuffix(backend.Clean(m.Prefix), "/")] = mountBackend{m}
	}
	return backend.Composite(Workspace(), routes)
}

// mountBackend serves one Mount as a backend.Backend (names relative to
// its prefix, namespaced by the call in ctx; no delete).
type mountBackend struct{ m Mount }

func (b mountBackend) name(p string) string {
	return strings.TrimPrefix(strings.TrimPrefix(backend.Clean(p), strings.TrimSuffix(b.m.Prefix, "/")), "/")
}

func (b mountBackend) Read(ctx context.Context, p string) ([]byte, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok {
		return nil, errNoCall
	}
	return b.m.Backend.Read(ctx, c, b.name(p))
}

func (b mountBackend) Write(ctx context.Context, p string, data []byte) error {
	c, ok := tool.CallFrom(ctx)
	if !ok {
		return errNoCall
	}
	return b.m.Backend.Update(ctx, c, b.name(p), func([]byte, bool) ([]byte, error) { return data, nil })
}

func (mountBackend) Delete(context.Context, string) error { return backend.ErrUnsupported }

func (b mountBackend) List(ctx context.Context, dir string, recursive bool) ([]backend.FileInfo, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok {
		return nil, errNoCall
	}
	prefix := b.name(dir)
	if prefix != "" {
		prefix += "/"
	}
	files, err := b.m.Backend.List(ctx, c, prefix)
	if err != nil {
		return nil, err
	}
	root := strings.TrimSuffix(backend.Clean(b.m.Prefix), "/")
	out := make([]backend.FileInfo, 0, len(files))
	for _, f := range files {
		out = append(out, backend.FileInfo{Path: root + "/" + f.Name, Size: f.Size})
	}
	if !recursive {
		out = backend.Children(out, backend.Clean(dir))
	}
	return out, nil
}
