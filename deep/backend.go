package deep

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/sandbox"
)

// FileInfo describes one entry of a backend listing.
type FileInfo struct {
	Path    string    `json:"path"` // virtual, absolute ("/notes/plan.md")
	Size    int64     `json:"size"`
	ModTime time.Time `json:"modified,omitempty"`
	IsDir   bool      `json:"is_dir,omitempty"`
}

// Backend is where the agent's file tools keep files (Deep Agents'
// BackendProtocol). Paths are virtual, absolute and clean ("/a/b.md").
// Implementations must be safe for concurrent use.
type Backend interface {
	// Read returns a file's content (fs.ErrNotExist when absent).
	Read(ctx context.Context, path string) ([]byte, error)
	// Write creates or replaces a file (parents implied).
	Write(ctx context.Context, path string, data []byte) error
	// Delete removes a file, or a directory and everything under it
	// (absent is not an error); ErrUnsupported hides the delete tool.
	Delete(ctx context.Context, path string) error
	// List returns the entries under dir: direct children (files and
	// directories), or every file below it when recursive.
	List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error)
}

// Executor is a backend that runs shell commands in its environment
// (Deep Agents' SandboxBackendProtocol): with one, the agent gets the
// execute tool.
type Executor interface {
	Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error)
}

// ExecResult is a command's combined output.
type ExecResult struct {
	Output   string `json:"output"`
	ExitCode int    `json:"exit_code"`
	TimedOut bool   `json:"timed_out,omitempty"`
}

// Deleter-less backends return ErrUnsupported from Delete.
var ErrUnsupported = errors.New("deep: operation not supported by this backend")

// cleanPath makes p a clean absolute virtual path ("" and relative paths
// resolve under "/"; ".." cannot climb above the root).
func cleanPath(p string) string {
	return path.Clean("/" + strings.TrimPrefix(strings.TrimSpace(p), "./"))
}

// under reports whether p is dir or below it.
func under(p, dir string) bool {
	return dir == "/" || p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}

// children turns recursive file paths under dir into its direct entries.
func children(files []FileInfo, dir string) []FileInfo {
	seen := map[string]bool{}
	var out []FileInfo
	base := strings.TrimSuffix(dir, "/") + "/"
	for _, f := range files {
		if !under(f.Path, dir) || f.Path == dir {
			continue
		}
		rest := strings.TrimPrefix(f.Path, base)
		if i := strings.Index(rest, "/"); i >= 0 {
			d := base + rest[:i]
			if !seen[d] {
				seen[d] = true
				out = append(out, FileInfo{Path: d, IsDir: true})
			}
			continue
		}
		out = append(out, f)
	}
	slices.SortFunc(out, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
	return out
}

// ——— StateBackend ———

// FileData is one file of StateBackend.
type FileData struct {
	Content  string    `json:"content"`
	Modified time.Time `json:"modified"`
}

// Files is StateBackend's channel: path → file; a nil entry in an update
// deletes the path.
var Files = kernel.NewReducedChannel("files", func(old, upd map[string]*FileData) map[string]*FileData {
	out := maps.Clone(old)
	if out == nil {
		out = map[string]*FileData{}
	}
	for k, v := range upd {
		if v == nil {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	return out
})

type stateBackend struct{}

// StateBackend keeps files in the thread's state (default): checkpointed
// with the conversation, private to the thread, gone with it.
func StateBackend() Backend { return stateBackend{} }

func stateFiles(ctx context.Context) map[string]*FileData {
	s, _ := agentkit.ToolState(ctx)
	return Files.Get(s)
}

func (stateBackend) Read(ctx context.Context, p string) ([]byte, error) {
	f, ok := stateFiles(ctx)[p]
	if !ok || f == nil {
		return nil, fs.ErrNotExist
	}
	return []byte(f.Content), nil
}

func (stateBackend) Write(ctx context.Context, p string, data []byte) error {
	if _, ok := agentkit.ToolState(ctx); !ok {
		return errors.New("deep: StateBackend needs an agent tool call")
	}
	agentkit.ToolWrites(ctx, Files.Set(map[string]*FileData{p: {Content: string(data), Modified: time.Now().UTC()}}))
	return nil
}

func (stateBackend) Delete(ctx context.Context, p string) error {
	del := map[string]*FileData{}
	for k := range stateFiles(ctx) {
		if under(k, p) {
			del[k] = nil
		}
	}
	if len(del) > 0 {
		agentkit.ToolWrites(ctx, Files.Set(del))
	}
	return nil
}

func (stateBackend) List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error) {
	var files []FileInfo
	for k, f := range stateFiles(ctx) {
		if f != nil && under(k, dir) {
			files = append(files, FileInfo{Path: k, Size: int64(len(f.Content)), ModTime: f.Modified})
		}
	}
	if recursive {
		slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
		return files, nil
	}
	return children(files, dir), nil
}

// ——— FilesystemBackend ———

type dirBackend struct{ root string }

// FilesystemBackend serves a real directory through os.Root: every path
// resolves inside root (no "..", no symlink escapes).
func FilesystemBackend(root string) Backend { return &dirBackend{root: root} }

func (b *dirBackend) open() (*os.Root, error) {
	if err := os.MkdirAll(b.root, 0o755); err != nil {
		return nil, err
	}
	return os.OpenRoot(b.root)
}

func rel(p string) string {
	if r := strings.TrimPrefix(p, "/"); r != "" {
		return r
	}
	return "."
}

func (b *dirBackend) Read(_ context.Context, p string) ([]byte, error) {
	r, err := b.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return r.ReadFile(rel(p))
}

func (b *dirBackend) Write(_ context.Context, p string, data []byte) error {
	r, err := b.open()
	if err != nil {
		return err
	}
	defer r.Close()
	name := rel(p)
	if dir := path.Dir(name); dir != "." {
		if err := r.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := name + ".tmp~"
	if err := r.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return r.Rename(tmp, name)
}

func (b *dirBackend) Delete(_ context.Context, p string) error {
	if p == "/" {
		return errors.New("deep: refusing to delete the root")
	}
	r, err := b.open()
	if err != nil {
		return err
	}
	defer r.Close()
	name := rel(p)
	var all []string
	err = fs.WalkDir(r.FS(), name, func(q string, _ fs.DirEntry, err error) error {
		if err == nil {
			all = append(all, q)
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) || len(all) == 0 {
		return nil
	}
	for i := len(all) - 1; i >= 0; i-- { // children before their directory
		if err := r.Remove(all[i]); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (b *dirBackend) List(_ context.Context, dir string, recursive bool) ([]FileInfo, error) {
	r, err := b.open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var out []FileInfo
	err = fs.WalkDir(r.FS(), rel(dir), func(q string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return fs.SkipAll
			}
			return nil
		}
		vp := "/" + q
		if q == "." {
			vp = "/"
		}
		if vp == dir {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		if !recursive {
			out = append(out, FileInfo{Path: vp, Size: info.Size(), ModTime: info.ModTime(), IsDir: d.IsDir()})
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.IsDir() {
			out = append(out, FileInfo{Path: vp, Size: info.Size(), ModTime: info.ModTime()})
		}
		return nil
	})
	slices.SortFunc(out, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
	return out, err
}

// ——— LocalShellBackend ———

type localShell struct {
	*dirBackend
	spec sandbox.Spec
}

// LocalShellBackend is FilesystemBackend plus the execute tool: commands
// run with bash in root, inside the platform sandbox (Seatbelt / bwrap)
// configured by spec (Mode "" = sandbox.ModeWorkspaceWrite; Workspace is
// root). Use sandbox.ModeNone only for trusted, local use.
func LocalShellBackend(root string, spec sandbox.Spec) Backend {
	if spec.Mode == "" {
		spec.Mode = sandbox.ModeWorkspaceWrite
	}
	spec.Workspace = root
	return &localShell{dirBackend: &dirBackend{root: root}, spec: spec}
}

const maxExecOutput = 100 << 10

func (b *localShell) Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	if err := os.MkdirAll(b.root, 0o755); err != nil {
		return ExecResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	argv := []string{"bash", "-c", command}
	var cmd *exec.Cmd
	if b.spec.Mode == sandbox.ModeNone {
		cmd = exec.CommandContext(ctx, argv[0], argv[1:]...)
	} else {
		var err error
		if cmd, err = b.spec.ImplOrDefault().Wrap(ctx, b.spec, argv); err != nil {
			return ExecResult{}, err
		}
	}
	cmd.Dir = b.root
	out, err := cmd.CombinedOutput()
	res := ExecResult{Output: string(out), TimedOut: ctx.Err() == context.DeadlineExceeded}
	if len(res.Output) > maxExecOutput {
		res.Output = res.Output[:maxExecOutput] + fmt.Sprintf("\n...(output truncated at %d KiB)", maxExecOutput>>10)
	}
	var ee *exec.ExitError
	switch {
	case errors.As(err, &ee):
		res.ExitCode = ee.ExitCode()
	case err != nil && !res.TimedOut:
		return res, err
	}
	return res, nil
}

// ——— StoreBackend ———

type storeBackend struct {
	st kvstore.Store
	ns func(rt *agentkit.Runtime) []string
}

// StoreBackend keeps files in a long-term store (Deep Agents'
// StoreBackend): they outlive the thread. namespace picks the space per
// call — per user, per assistant or per thread (nil = one space,
// ["files"]). Use it for /memories/ through CompositeBackend.
func StoreBackend(st kvstore.Store, namespace func(rt *agentkit.Runtime) []string) Backend {
	if namespace == nil {
		namespace = func(*agentkit.Runtime) []string { return []string{"files"} }
	}
	return &storeBackend{st: st, ns: namespace}
}

// PerThread, PerAgent and PerUser are StoreBackend namespaces; PerUser
// reads the user from the run-time context with id.
func PerThread(rt *agentkit.Runtime) []string { return []string{"threads", label(rt.Thread), "files"} }
func PerAgent(rt *agentkit.Runtime) []string  { return []string{"agents", label(rt.Agent), "files"} }
func PerUser(id func(rt *agentkit.Runtime) string) func(*agentkit.Runtime) []string {
	return func(rt *agentkit.Runtime) []string { return []string{"users", label(id(rt)), "files"} }
}

func label(s string) string {
	if s = strings.ReplaceAll(s, "/", "_"); s == "" {
		return "_"
	}
	return s
}

func (b *storeBackend) space(ctx context.Context) []string {
	rt := agentkit.RuntimeOf(ctx)
	if rt == nil {
		rt = &agentkit.Runtime{}
	}
	return b.ns(rt)
}

type storedFile struct {
	Content  string    `json:"content"`
	Modified time.Time `json:"modified"`
}

func (b *storeBackend) Read(ctx context.Context, p string) ([]byte, error) {
	it, err := b.st.Get(ctx, b.space(ctx), p)
	if errors.Is(err, kvstore.ErrNotFound) {
		return nil, fs.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	var f storedFile
	if err := it.Decode(&f); err != nil {
		return nil, err
	}
	return []byte(f.Content), nil
}

func (b *storeBackend) Write(ctx context.Context, p string, data []byte) error {
	return b.st.Put(ctx, b.space(ctx), p, storedFile{Content: string(data), Modified: time.Now().UTC()}, kvstore.IndexFields("content"))
}

func (b *storeBackend) all(ctx context.Context) ([]kvstore.Item, error) {
	return b.st.Search(ctx, kvstore.Query{Prefix: b.space(ctx), Limit: 100000})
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
		files = append(files, FileInfo{Path: it.Key, Size: int64(len(f.Content)), ModTime: f.Modified})
	}
	if recursive {
		slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
		return files, nil
	}
	return children(files, dir), nil
}

// ——— CompositeBackend ———

type route struct {
	prefix string // "/memories"
	b      Backend
}

type composite struct {
	def    Backend
	routes []route // longest prefix first
}

// CompositeBackend routes path prefixes ("/memories/") to other backends
// and everything else to def (Deep Agents' CompositeBackend). The routed
// backend sees the same absolute path. execute runs in def when def is an
// Executor.
func CompositeBackend(def Backend, routes map[string]Backend) Backend {
	c := &composite{def: def}
	for p, b := range routes {
		c.routes = append(c.routes, route{prefix: strings.TrimSuffix(cleanPath(p), "/"), b: b})
	}
	slices.SortFunc(c.routes, func(a, b route) int { return len(b.prefix) - len(a.prefix) })
	if _, ok := def.(Executor); ok {
		return &compositeExec{c}
	}
	return c
}

func (c *composite) pick(p string) Backend {
	for _, r := range c.routes {
		if under(p, r.prefix) {
			return r.b
		}
	}
	return c.def
}

func (c *composite) Read(ctx context.Context, p string) ([]byte, error) {
	return c.pick(p).Read(ctx, p)
}
func (c *composite) Write(ctx context.Context, p string, data []byte) error {
	return c.pick(p).Write(ctx, p, data)
}
func (c *composite) Delete(ctx context.Context, p string) error {
	if err := c.pick(p).Delete(ctx, p); err != nil {
		return err
	}
	// routes below p go with it
	for _, r := range c.routes {
		if r.prefix != p && under(r.prefix, p) && c.pick(p) != r.b {
			if err := r.b.Delete(ctx, r.prefix); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *composite) List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error) {
	files, err := c.pick(dir).List(ctx, dir, recursive)
	if err != nil {
		return nil, err
	}
	// routes below dir show up as directories (or their files)
	for _, r := range c.routes {
		if r.prefix == dir || !under(r.prefix, dir) || c.pick(dir) == r.b {
			continue
		}
		if recursive {
			more, err := r.b.List(ctx, r.prefix, true)
			if err != nil {
				return nil, err
			}
			files = append(files, more...)
		} else {
			files = append(files, FileInfo{Path: r.prefix, IsDir: true})
		}
	}
	if !recursive {
		files = children(files, dir)
	}
	slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
	return slices.CompactFunc(files, func(a, b FileInfo) bool { return a.Path == b.Path }), nil
}

type compositeExec struct{ *composite }

func (c *compositeExec) Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	return c.def.(Executor).Execute(ctx, command, timeout)
}
