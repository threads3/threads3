package deep

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/kv"
)

// The backend protocol lives in package backend (host-independent); deep
// re-exports it and adds the agent-state and store backends.
type (
	FileInfo   = backend.FileInfo
	Backend    = backend.Backend
	Executor   = backend.Executor
	Grepper    = backend.Grepper
	GrepQuery  = backend.GrepQuery
	GrepMatch  = backend.GrepMatch
	ExecResult = backend.ExecResult
	// LineReader, StreamExecutor, BatchWriter and BatchReader are the
	// optional capabilities (windowed reads, live output, batch transfer).
	LineReader     = backend.LineReader
	Lines          = backend.Lines
	StreamExecutor = backend.StreamExecutor
	BatchWriter    = backend.BatchWriter
	BatchReader    = backend.BatchReader
)

var (
	// ErrUnsupported: a backend cannot do the operation.
	ErrUnsupported = backend.ErrUnsupported
	// IgnoredDirs are skipped by grep and glob below the searched directory.
	IgnoredDirs = backend.IgnoredDirs
	// FilesystemBackend, LocalShellBackend and CompositeBackend are
	// backend.Filesystem, LocalShell and Composite.
	FilesystemBackend = backend.Filesystem
	LocalShellBackend = backend.LocalShell
	CompositeBackend  = backend.Composite
)

func cleanPath(p string) string  { return backend.Clean(p) }
func under(p, dir string) bool   { return backend.Under(p, dir) }
func ignored(p, dir string) bool { return backend.Ignored(p, dir) }

// ——— StateBackend ———

// FileData is one file of StateBackend: text in Content, a file that is
// not UTF-8 (an image, a PDF) in Data — JSON checkpoints would replace
// its invalid bytes. Bytes returns either.
type FileData struct {
	Content  string    `json:"content"`
	Data     []byte    `json:"data,omitempty"`
	Modified time.Time `json:"modified"`
}

// Bytes is the file's content.
func (f *FileData) Bytes() []byte {
	if f.Data != nil {
		return f.Data
	}
	return []byte(f.Content)
}

// newFileData keeps data as text when it is UTF-8.
func newFileData(data []byte) *FileData {
	if utf8.Valid(data) {
		return &FileData{Content: string(data), Modified: time.Now().UTC()}
	}
	return &FileData{Data: bytes.Clone(data), Modified: time.Now().UTC()}
}

type stateBackend struct{}

// StateBackend keeps files in the thread's state (default): checkpointed
// with the conversation, private to the thread, gone with it.
func StateBackend() Backend { return stateBackend{} }

func stateFiles(ctx context.Context) map[string]*FileData {
	files, err := projectFiles(stateEntries(ctx))
	if err != nil || files == nil {
		return map[string]*FileData{}
	}
	return files
}

func (stateBackend) Read(ctx context.Context, p string) ([]byte, error) {
	f, ok := stateFiles(ctx)[p]
	if !ok || f == nil {
		return nil, fs.ErrNotExist
	}
	return f.Bytes(), nil
}

func (stateBackend) Write(ctx context.Context, p string, data []byte) error {
	e, err := fileUpdateEntry(map[string]*FileData{p: newFileData(data)})
	if err != nil {
		return err
	}
	return writeStateEntries(ctx, e)
}

func (stateBackend) Delete(ctx context.Context, p string) error {
	// Always emit a tombstone for the exact path, even when the pre-call state
	// has no such file. StateBackend mutations are append-only log entries, so
	// a delete after a write in the same tool call must still queue a visible
	// compensating tombstone; looking only at the pre-call projection would
	// incorrectly turn that delete into a no-op. Recursive children are still
	// tombstoned as before.
	del := map[string]*FileData{p: nil}
	for k := range stateFiles(ctx) {
		if k != p && under(k, p) {
			del[k] = nil
		}
	}
	e, err := fileUpdateEntry(del)
	if err != nil {
		return err
	}
	return writeStateEntries(ctx, e)
}

func (stateBackend) List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error) {
	var files []FileInfo
	for k, f := range stateFiles(ctx) {
		if f != nil && under(k, dir) {
			files = append(files, FileInfo{Path: k, Size: int64(len(f.Bytes())), ModTime: f.Modified})
		}
	}
	if recursive {
		slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
		return files, nil
	}
	return backend.Children(files, dir), nil
}

// ——— FilesystemBackend ———

type storeBackend struct {
	st kv.Store
	ns Namespace
}

// Namespace picks the long-term store namespace of a backend operation.
type Namespace func(context.Context, *agent.Runtime) []string

// StoreBackend keeps files in a long-term store (Deep Agents'
// StoreBackend): they outlive the thread. namespace picks the space per
// call — per user, per assistant or per thread (nil = one space,
// ["files"]). Use it for /memories/ through CompositeBackend.
func StoreBackend(st kv.Store, namespace Namespace) Backend {
	if namespace == nil {
		namespace = func(context.Context, *agent.Runtime) []string { return []string{"files"} }
	}
	return &storeBackend{st: st, ns: namespace}
}

// PerThread, PerAgent and PerUser are StoreBackend namespaces; PerUser
// reads the user from the run-time context with id.
func PerThread(_ context.Context, rt *agent.Runtime) []string {
	return []string{"threads", label(rt.Thread), "files"}
}
func PerAgent(_ context.Context, rt *agent.Runtime) []string {
	return []string{"agents", label(rt.Agent), "files"}
}
func PerUser(id func(context.Context) string) Namespace {
	return func(ctx context.Context, _ *agent.Runtime) []string {
		return []string{"users", label(id(ctx)), "files"}
	}
}

func label(s string) string {
	if s = strings.ReplaceAll(s, "/", "_"); s == "" {
		return "_"
	}
	return s
}

func (b *storeBackend) space(ctx context.Context) []string {
	rt := agent.RuntimeOf(ctx)
	if rt == nil {
		rt = &agent.Runtime{}
	}
	return b.ns(ctx, rt)
}

// storedFile is a StoreBackend item: text in Content (indexed for
// search), anything that is not UTF-8 in Data (JSON would replace the
// invalid bytes).
type storedFile struct {
	Content  string    `json:"content"`
	Data     []byte    `json:"data,omitempty"`
	Modified time.Time `json:"modified"`
}

func (f storedFile) bytes() []byte {
	if f.Data != nil {
		return f.Data
	}
	return []byte(f.Content)
}

func (b *storeBackend) Read(ctx context.Context, p string) ([]byte, error) {
	it, err := b.st.Get(ctx, b.space(ctx), p)
	if errors.Is(err, kv.ErrNotFound) {
		return nil, fs.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	var f storedFile
	if err := it.Decode(&f); err != nil {
		return nil, err
	}
	return f.bytes(), nil
}

func (b *storeBackend) Write(ctx context.Context, p string, data []byte) error {
	f := storedFile{Content: string(data), Modified: time.Now().UTC()}
	if !utf8.Valid(data) {
		f = storedFile{Data: bytes.Clone(data), Modified: f.Modified}
	}
	return b.st.Put(ctx, b.space(ctx), p, f, kv.IndexFields("content"))
}

func (b *storeBackend) all(ctx context.Context) ([]kv.Item, error) {
	return b.st.Search(ctx, kv.Query{Prefix: b.space(ctx), Limit: 100000})
}

func (b *storeBackend) Delete(ctx context.Context, p string) error {
	items, err := b.all(ctx)
	if err != nil {
		return err
	}
	ns := b.space(ctx)
	for _, it := range items {
		if slices.Equal(it.Namespace, ns) && under(it.Key, p) {
			if err := b.st.Delete(ctx, ns, it.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *storeBackend) List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error) {
	items, err := b.all(ctx)
	if err != nil {
		return nil, err
	}
	ns := b.space(ctx)
	var files []FileInfo
	for _, it := range items {
		if !slices.Equal(it.Namespace, ns) || !under(it.Key, dir) {
			continue
		}
		var f storedFile
		_ = it.Decode(&f)
		files = append(files, FileInfo{Path: it.Key, Size: int64(len(f.bytes())), ModTime: f.Modified})
	}
	if recursive {
		slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
		return files, nil
	}
	return backend.Children(files, dir), nil
}

// ——— CompositeBackend ———
