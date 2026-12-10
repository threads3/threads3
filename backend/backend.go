// Package backend is where agent file tools keep files (Deep Agents'
// BackendProtocol): the Backend interface with its optional Executor and
// Grepper capabilities, and the host-independent implementations — a real
// directory (Filesystem), a directory with a sandboxed shell (LocalShell)
// and path routing (Composite). Paths are virtual, absolute and clean
// ("/a/b.md"). Agent-state and long-term-store backends live in deep.
package backend

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/sandbox"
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

// Grepper is an optional Backend capability: content search where the
// files are (a sandbox runs one grep instead of one read per file).
// Grep returns ErrUnsupported to let the grep tool scan the files itself.
type Grepper interface {
	Grep(ctx context.Context, q GrepQuery) ([]GrepMatch, error)
}

// GrepQuery is one search: a regular expression (RE2 syntax; shell-based
// backends use grep -E, which agrees on the common subset) over the
// files below Dir, optionally only those whose base name matches Glob's
// last element, at most Max matches (0 = no limit).
type GrepQuery struct {
	Pattern, Dir, Glob string
	Max                int
}

// GrepMatch is one matching line.
type GrepMatch struct {
	Path string `json:"path"`
	Line int    `json:"line"`
	Text string `json:"text"`
}

// IgnoredDirs are skipped by grep and glob below the searched directory
// (search inside one by naming it as the path); shared with the engine's
// coding tools.
var IgnoredDirs = []string{".git", "node_modules", ".venv", "__pycache__", ".threads3"}

// ignored reports whether p lies in an IgnoredDirs directory below dir.
func Ignored(p, dir string) bool {
	rel := strings.TrimPrefix(strings.TrimPrefix(p, dir), "/")
	segs := strings.Split(rel, "/")
	for _, seg := range segs[:len(segs)-1] {
		if slices.Contains(IgnoredDirs, seg) {
			return true
		}
	}
	return false
}

// ExecResult is a command's combined output.
type ExecResult struct {
	Output   string `json:"output"`
	ExitCode int    `json:"exit_code"`
	TimedOut bool   `json:"timed_out,omitempty"`
}

// Deleter-less backends return ErrUnsupported from Delete.
var ErrUnsupported = errors.New("backend: operation not supported by this backend")

// Clean makes p a clean absolute virtual path ("" and relative paths
// resolve under "/"; ".." cannot climb above the root). Spaces are part of
// the first and last path elements just as they are inside any other
// element on systems whose filesystems treat them as significant: Unix
// filesystems permit names such as "notes ", and silently trimming them
// would make permission and sandbox checks authorize a different file than
// the caller named. Windows is the exception because ordinary Win32 file
// APIs do not treat trailing spaces or dots as significant. It is idempotent:
// a cleaned path
// cleans to itself, so a path checked once names the same file wherever it
// is cleaned again.
func Clean(p string) string {
	for {
		c := path.Clean("/" + strings.TrimPrefix(p, "./"))
		if runtime.GOOS == "windows" {
			c = cleanWindowsPathSegments(c)
		}
		if c == p {
			return c
		}
		p = c
	}
}

// cleanWindowsPathSegments applies the part of Win32 path canonicalization
// that matters for confinement: trailing spaces and dots in a path segment
// are not significant to ordinary Windows filesystem APIs. They must be
// removed after path.Clean has resolved dot-dot navigation; removing them
// first could turn the literal traversal segment ".." into an empty name and
// accidentally permit a path that the caller did not name. This helper is not
// a complete Windows canonicalizer (case sensitivity can vary by filesystem
// and directory), but it prevents the portable trailing-space spelling from
// becoming a second unchecked name for the same file on Windows.
func cleanWindowsPathSegments(p string) string {
	parts := strings.Split(p, "/")
	for i := 1; i < len(parts); i++ {
		parts[i] = strings.TrimRight(parts[i], " .")
	}
	return path.Clean(strings.Join(parts, "/"))
}

// under reports whether p is dir or below it.
func Under(p, dir string) bool {
	return dir == "/" || p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}

// Children turns recursive file paths under dir into its direct entries.
func Children(files []FileInfo, dir string) []FileInfo {
	seen := map[string]bool{}
	var out []FileInfo
	base := strings.TrimSuffix(dir, "/") + "/"
	for _, f := range files {
		if !Under(f.Path, dir) || f.Path == dir {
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

type dirBackend struct{ root string }

// FilesystemBackend serves a real directory through os.Root: every path
// resolves inside root (no "..", no symlink escapes).
func Filesystem(root string) Backend { return &dirBackend{root: root} }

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

// IsDirectory is an exact type probe for callers that cannot afford to
// confuse a missing file with a directory (notably patch rollback). Stat
// needs execute permission on the parents but not read permission on the
// containing directory, so it is weaker than List.
func (b *dirBackend) IsDirectory(_ context.Context, p string) (bool, error) {
	r, err := b.open()
	if err != nil {
		return false, err
	}
	defer r.Close()
	st, err := r.Stat(rel(p))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return st.IsDir(), nil
}

// IsSymlink is an exact final-component probe. It uses Lstat because
// deleting a symlink removes the link itself; treating it as its target
// would make atomic patch rollback restore the wrong kind of entry.
func (b *dirBackend) IsSymlink(_ context.Context, p string) (bool, error) {
	r, err := b.open()
	if err != nil {
		return false, err
	}
	defer r.Close()
	st, err := r.Lstat(rel(p))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return st.Mode()&os.ModeSymlink != 0, nil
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
	// a temporary name of its own per write: concurrent writes of one file
	// must not rename each other's temporary away (last rename wins)
	tmp := name + "." + strings.TrimPrefix(id.New(""), "_") + tmpSuffix
	if err := r.WriteFile(tmp, data, 0o644); err != nil {
		_ = r.Remove(tmp)
		return err
	}
	if err := r.Rename(tmp, name); err != nil {
		_ = r.Remove(tmp)
		return err
	}
	return nil
}

// tmpSuffix ends the temporary files of writes in progress (hidden from
// listings).
const tmpSuffix = ".tmp~"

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
	start := rel(dir)
	ig := &ignores{}
	var stack []ignoreFrame
	if recursive {
		// .gitignore files from the searched directory up apply to
		// everything below; deeper ones are loaded during the walk.
		for _, anc := range ignoreAncestors(start) {
			data, rerr := r.ReadFile(path.Join(anc, ".gitignore"))
			if rerr != nil {
				data = nil
			}
			ig.load(anc, data)
		}
	}
	err = fs.WalkDir(r.FS(), start, func(q string, d fs.DirEntry, err error) error {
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
		if vp == dir || !d.IsDir() && strings.HasSuffix(q, tmpSuffix) {
			return nil
		}
		if recursive {
			for len(stack) > 0 && !underDir(stack[len(stack)-1].dir, q) {
				ig.pats = ig.pats[:len(ig.pats)-stack[len(stack)-1].n]
				stack = stack[:len(stack)-1]
			}
			if d.IsDir() {
				if ig.ignored(q, true) {
					return fs.SkipDir
				}
				n0 := len(ig.pats)
				data, rerr := r.ReadFile(q + "/.gitignore")
				if rerr != nil {
					data = nil
				}
				ig.load(q, data)
				stack = append(stack, ignoreFrame{dir: q, n: len(ig.pats) - n0})
			} else if ig.ignored(q, false) {
				return nil
			}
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
func LocalShell(root string, spec sandbox.Spec) Backend {
	if spec.Mode == "" {
		spec.Mode = sandbox.ModeWorkspaceWrite
	}
	spec.Workspace = root
	return &localShell{dirBackend: &dirBackend{root: root}, spec: spec}
}

const maxExecOutput = 100 << 10

func (b *localShell) Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	return b.ExecuteStream(ctx, command, timeout, nil)
}

// execWaitDelay: after a timeout kills the shell, background children
// still holding the output pipe get this long before it is closed.
const execWaitDelay = 2 * time.Second

// capped keeps the first max bytes of a command's output and forwards
// every chunk to out.
type capped struct {
	mu  sync.Mutex
	buf []byte
	max int
	out func([]byte)
}

func (c *capped) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if room := c.max + 1 - len(c.buf); room > 0 {
		c.buf = append(c.buf, p[:min(len(p), room)]...)
	}
	if c.out != nil {
		c.out(slices.Clone(p))
	}
	return len(p), nil
}

// ExecuteStream implements StreamExecutor (out may be nil).
func (b *localShell) ExecuteStream(ctx context.Context, command string, timeout time.Duration, out func([]byte)) (ExecResult, error) {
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
	w := &capped{max: maxExecOutput, out: out}
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = w, w, execWaitDelay
	err := cmd.Run()
	if errors.Is(err, exec.ErrWaitDelay) {
		err = nil // the shell exited; a background child kept the pipe open
	}
	w.mu.Lock()
	res := ExecResult{Output: string(w.buf), TimedOut: ctx.Err() == context.DeadlineExceeded}
	w.mu.Unlock()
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
func Composite(def Backend, routes map[string]Backend) Backend {
	c := &composite{def: def}
	for p, b := range routes {
		c.routes = append(c.routes, route{prefix: strings.TrimSuffix(Clean(p), "/"), b: b})
	}
	slices.SortFunc(c.routes, func(a, b route) int { return len(b.prefix) - len(a.prefix) })
	if _, ok := def.(Executor); ok {
		return &compositeExec{c}
	}
	return c
}

// Grep delegates to the backend serving dir when it can search and no
// other route lies below dir.
func (c *composite) Grep(ctx context.Context, q GrepQuery) ([]GrepMatch, error) {
	b := c.pick(q.Dir)
	g, ok := b.(Grepper)
	if !ok {
		return nil, ErrUnsupported
	}
	for _, r := range c.routes {
		if r.b != b && Under(r.prefix, q.Dir) {
			return nil, ErrUnsupported
		}
	}
	return g.Grep(ctx, q)
}

func (c *composite) pick(p string) Backend {
	for _, r := range c.routes {
		if Under(p, r.prefix) {
			return r.b
		}
	}
	return c.def
}

// IsDirectory forwards the optional exact type probe to the backend serving
// p. ErrUnsupported means the routed backend has no probe; callers can then
// fall back to a listing-based check.
func (c *composite) IsDirectory(ctx context.Context, p string) (bool, error) {
	// Routes are virtual directories even when the default backend has no
	// corresponding physical directory. This includes both the mount point
	// itself and its virtual parents (/task for /task/sub). Check them before
	// forwarding: an exact probe of the default backend does not know about
	// the composite namespace and its false answer must not hide a route.
	for _, r := range c.routes {
		if Under(r.prefix, p) {
			return true, nil
		}
	}
	probe, ok := c.pick(p).(interface {
		IsDirectory(context.Context, string) (bool, error)
	})
	if !ok {
		return false, ErrUnsupported
	}
	return probe.IsDirectory(ctx, p)
}

// IsSymlink forwards the optional exact final-component probe to the
// backend serving p.
func (c *composite) IsSymlink(ctx context.Context, p string) (bool, error) {
	probe, ok := c.pick(p).(interface {
		IsSymlink(context.Context, string) (bool, error)
	})
	if !ok {
		return false, ErrUnsupported
	}
	return probe.IsSymlink(ctx, p)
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
		if r.prefix != p && Under(r.prefix, p) && c.pick(p) != r.b {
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
		if r.prefix == dir || !Under(r.prefix, dir) || c.pick(dir) == r.b {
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
		files = Children(files, dir)
	}
	slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) })
	return slices.CompactFunc(files, func(a, b FileInfo) bool { return a.Path == b.Path }), nil
}

type compositeExec struct{ *composite }

func (c *compositeExec) Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	return c.def.(Executor).Execute(ctx, command, timeout)
}

// Route is the backend serving p: the route of a Composite, else b.
func Route(b Backend, p string) Backend {
	switch c := b.(type) {
	case *composite:
		return Route(c.pick(p), p)
	case *compositeExec:
		return Route(c.pick(p), p)
	}
	return b
}
