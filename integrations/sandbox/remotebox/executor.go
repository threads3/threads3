package remotebox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/patchapply"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

// Tools are the coding tools that run inside a sandbox.
var Tools = []string{"bash", "read_file", "write_file", "edit_file", "apply_patch", "list_dir", "glob", "grep", "todo_write"}

// NetSuffix on an environment ("e2b:net") lets its sandboxes reach the
// internet.
const NetSuffix = ":net"

// Config configures an Executor.
type Config struct {
	Driver  Driver
	Idle    time.Duration // kill a task's sandbox after this idle time (default 10m)
	Max     int           // concurrently live sandboxes (default 20)
	Workdir string        // working directory in the sandbox (default /home/user/workspace)
	Log     *slog.Logger
}

// Executor implements engine.RemoteExecutor: each (scope, task,
// environment) gets its own sandbox, so sessions never see each other's
// files and a runaway command only burns its own sandbox.
type Executor struct {
	cfg    Config
	mu     sync.Mutex
	boxes  map[string]*box
	stop   chan struct{}
	closed bool
}

type box struct {
	mu       sync.Mutex // serializes creation and calls of one task
	sb       Instance
	last     time.Time
	extended time.Time
	busy     int
}

// NewExecutor returns an executor and starts its idle reaper.
func NewExecutor(cfg Config) *Executor {
	if cfg.Idle <= 0 {
		cfg.Idle = 10 * time.Minute
	}
	if cfg.Max <= 0 {
		cfg.Max = 20
	}
	if cfg.Workdir == "" {
		cfg.Workdir = "/home/user/workspace"
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	x := &Executor{cfg: cfg, boxes: map[string]*box{}, stop: make(chan struct{})}
	go x.reap()
	return x
}

// Handles implements engine.RemoteExecutor.
func (x *Executor) Handles(name string) bool { return slices.Contains(Tools, name) }

// Live reports the number of live sandboxes.
func (x *Executor) Live() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.boxes)
}

// Close kills every sandbox.
func (x *Executor) Close() {
	x.mu.Lock()
	if x.closed {
		x.mu.Unlock()
		return
	}
	x.closed = true
	close(x.stop)
	boxes := x.boxes
	x.boxes = map[string]*box{}
	x.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, b := range boxes {
		if b.sb != nil {
			_ = b.sb.Kill(ctx)
		}
	}
}

func (x *Executor) ttl() time.Duration { return x.cfg.Idle + 2*time.Minute }

func (x *Executor) reap() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-x.stop:
			return
		case <-t.C:
			x.ReapIdle(time.Now())
		}
	}
}

// ReapIdle kills the sandboxes idle since before now - Idle.
func (x *Executor) ReapIdle(now time.Time) {
	var kill []Instance
	x.mu.Lock()
	for k, b := range x.boxes {
		if b.busy == 0 && now.Sub(b.last) > x.cfg.Idle {
			if b.sb != nil {
				kill = append(kill, b.sb)
			}
			delete(x.boxes, k)
		}
	}
	x.mu.Unlock()
	for _, sb := range kill {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := sb.Kill(ctx); err != nil {
			x.cfg.Log.Warn("sandbox: kill idle sandbox", "provider", x.cfg.Driver.Name(), "sandbox", sb.ID(), "err", err)
		}
		cancel()
	}
}

// acquire returns the task's box (busy-marked) or an error result.
func (x *Executor) acquire(key string) (*box, *tool.Result) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		r := tool.TextResult("capability_missing: the "+x.cfg.Driver.Name()+" executor is shut down", true)
		return nil, &r
	}
	b := x.boxes[key]
	if b == nil {
		if len(x.boxes) >= x.cfg.Max {
			r := tool.TextResult(fmt.Sprintf("capability_missing: all %d %s sandboxes are in use; try again shortly", x.cfg.Max, x.cfg.Driver.Name()), true)
			return nil, &r
		}
		b = &box{}
		x.boxes[key] = b
	}
	b.busy++
	b.last = time.Now()
	return b, nil
}

func (x *Executor) release(key string, b *box, drop bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	b.busy--
	b.last = time.Now()
	if drop && x.boxes[key] == b {
		delete(x.boxes, key)
	}
}

// ensure creates the sandbox on first use and keeps its TTL ahead of the
// idle timeout; caller holds b.mu.
func (x *Executor) ensure(ctx context.Context, b *box, scope, task, env string) error {
	if b.sb == nil {
		sb, err := x.cfg.Driver.Create(ctx, CreateOptions{TTL: x.ttl(), Internet: strings.HasSuffix(env, NetSuffix),
			Labels: map[string]string{"threads3_scope": scope, "threads3_task": task}})
		if err != nil {
			return err
		}
		if _, err := sb.Exec(ctx, "mkdir -p "+ShQuote(x.cfg.Workdir), "/", nil); err != nil {
			_ = sb.Kill(context.Background())
			return err
		}
		b.sb, b.extended = sb, time.Now()
		return nil
	}
	if time.Since(b.extended) > time.Minute {
		if err := b.sb.Keepalive(ctx, x.ttl()); err != nil {
			return err
		}
		b.extended = time.Now()
	}
	return nil
}

// Execute implements engine.RemoteExecutor.
func (x *Executor) Execute(ctx context.Context, scope, env string, spec tool.Spec, c tool.Call) (tool.Result, error) {
	if spec.Name == "todo_write" { // pure plan bookkeeping: nothing to run remotely
		for _, t := range coding.ShellTools() {
			if t.Spec().Name == spec.Name {
				return t.Execute(ctx, c)
			}
		}
	}
	task := c.TaskID
	if task == "" {
		task = c.RunID
	}
	key := scope + "\x00" + task + "\x00" + env
	b, bad := x.acquire(key)
	if bad != nil {
		return *bad, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	name, note := x.cfg.Driver.Name(), ""
	for attempt := 0; ; attempt++ {
		err := x.ensure(ctx, b, scope, task, env)
		if errors.Is(err, ErrGone) && attempt == 0 {
			b.sb = nil
			continue
		}
		if err != nil {
			x.release(key, b, true)
			return tool.TextResult("capability_missing: "+name+" sandbox unavailable: "+err.Error(), true), nil
		}
		res, err := x.run(ctx, b.sb, spec.Name, c)
		if errors.Is(err, ErrGone) && attempt == 0 {
			// expired or killed underneath us: start over once in a fresh sandbox
			b.sb = nil
			note = "[the " + name + " sandbox had expired and was recreated; files from earlier calls are gone]\n"
			continue
		}
		x.release(key, b, false)
		if err != nil {
			if ctx.Err() != nil {
				return tool.Result{}, ctx.Err()
			}
			return tool.TextResult(note+spec.Name+": "+err.Error(), true), nil
		}
		if note != "" && len(res.Content) > 0 {
			res.Content[0].Text = note + res.Content[0].Text
		}
		return res, nil
	}
}

func (x *Executor) abs(p string) string {
	if p == "" || p == "." {
		return x.cfg.Workdir
	}
	if strings.HasPrefix(p, "/") {
		return path.Clean(p)
	}
	return path.Join(x.cfg.Workdir, p)
}

func (x *Executor) rel(p string) string {
	if r, ok := strings.CutPrefix(p, x.cfg.Workdir+"/"); ok {
		return r
	}
	return p
}

// instancePatchBackend adapts the deliberately small remote Instance file
// API to patchapply.Backend. Instance has no Delete method, so deletion uses
// rm inside the sandbox; unlike the historical apply_patch path, a non-zero
// rm exit status is an error instead of being mistaken for a successful
// delete.
type instancePatchBackend struct{ sb Instance }

func (b instancePatchBackend) Read(ctx context.Context, p string) ([]byte, error) {
	return b.sb.ReadFile(ctx, p)
}

func (b instancePatchBackend) Write(ctx context.Context, p string, data []byte) error {
	return b.sb.WriteFile(ctx, p, data)
}

// IsDirectory distinguishes a directory from a merely absent regular file.
// Several provider ReadFile implementations use test -f and therefore report
// both cases as fs.ErrNotExist; rollback must never guess that a directory is
// a file it created.
func (b instancePatchBackend) IsDirectory(ctx context.Context, p string) (bool, error) {
	r, err := b.sb.Exec(ctx, "test -d "+ShQuote(p), "/", nil)
	if err != nil {
		return false, err
	}
	if r.TimedOut {
		return false, errors.New("test -d timed out")
	}
	switch r.ExitCode {
	case 0:
		return true, nil
	case 1:
		return false, nil
	default:
		return false, fmt.Errorf("test -d exited %d", r.ExitCode)
	}
}

// IsSymlink distinguishes the link entry itself from the regular file it
// points to. POSIX test -L is exact and does not require reading the target.
func (b instancePatchBackend) IsSymlink(ctx context.Context, p string) (bool, error) {
	r, err := b.sb.Exec(ctx, "test -L "+ShQuote(p), "/", nil)
	if err != nil {
		return false, err
	}
	if r.TimedOut {
		return false, errors.New("test -L timed out")
	}
	switch r.ExitCode {
	case 0:
		return true, nil
	case 1:
		return false, nil
	default:
		return false, fmt.Errorf("test -L exited %d", r.ExitCode)
	}
}

func (b instancePatchBackend) Delete(ctx context.Context, p string) error {
	var out bytes.Buffer
	r, err := b.sb.Exec(ctx, "rm -f -- "+ShQuote(p), "/", func(chunk []byte) { out.Write(chunk) })
	if err != nil {
		return err
	}
	if r.TimedOut {
		return errors.New("rm timed out")
	}
	if r.ExitCode != 0 {
		msg := strings.TrimSpace(out.String())
		if msg == "" {
			msg = "no output"
		}
		return fmt.Errorf("rm exited %d: %s", r.ExitCode, msg)
	}
	return nil
}

func errRes(format string, a ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, a...), true)
}

func decode[T any](c tool.Call) (T, error) {
	var v T
	err := json.Unmarshal(c.Input, &v)
	return v, err
}

// run executes one tool in sb; transport errors are returned as errors
// (ErrGone triggers a sandbox restart), tool failures as error results.
func (x *Executor) run(ctx context.Context, sb Instance, name string, c tool.Call) (tool.Result, error) {
	switch name {
	case "bash":
		a, err := decode[struct {
			Command         string `json:"command"`
			Timeout         int    `json:"timeout"`
			RunInBackground bool   `json:"run_in_background"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		if a.RunInBackground {
			return errRes("run_in_background is not available in the %s sandbox; run the command in the foreground (or start it with nohup … & and poll its output file)", x.cfg.Driver.Name()), nil
		}
		timeout := time.Duration(a.Timeout) * time.Second
		if timeout <= 0 {
			timeout = coding.BashDefaultTimeout
		}
		timeout = min(timeout, coding.BashMaxTimeout)
		tctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		emit := c.Emit
		if emit == nil {
			emit = func(string, any) {}
		}
		out := coding.NewOutputStream(c.CallID, emit)
		defer out.Close()
		r, err := sb.Exec(tctx, a.Command, x.cfg.Workdir, func(b []byte) { _, _ = out.Write(b) })
		if err != nil {
			return tool.Result{}, err
		}
		if r.TimedOut && ctx.Err() != nil {
			return tool.Result{}, ctx.Err()
		}
		return coding.BashResult(out.String(), r.ExitCode, r.TimedOut, timeout), nil
	case "read_file":
		a, err := decode[struct {
			Path   string `json:"path"`
			Offset int    `json:"offset"`
			Limit  int    `json:"limit"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		data, err := sb.ReadFile(ctx, x.abs(a.Path))
		if errors.Is(err, fs.ErrNotExist) {
			return errRes("read %s: no such file or directory", a.Path), nil
		}
		if err != nil {
			return tool.Result{}, err
		}
		return coding.FormatRead(data, a.Path, a.Offset, a.Limit), nil
	case "write_file":
		a, err := decode[struct {
			Path    string `json:"path"`
			Content string `json:"content"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		if err := sb.WriteFile(ctx, x.abs(a.Path), []byte(a.Content)); err != nil {
			return tool.Result{}, err
		}
		return tool.TextResult(fmt.Sprintf("wrote %s (%d bytes)", a.Path, len(a.Content)), false), nil
	case "edit_file":
		a, err := decode[struct {
			Path       string `json:"path"`
			OldString  string `json:"old_string"`
			NewString  string `json:"new_string"`
			ReplaceAll bool   `json:"replace_all"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		if a.OldString == "" {
			return errRes("old_string must not be empty"), nil
		}
		data, err := sb.ReadFile(ctx, x.abs(a.Path))
		if errors.Is(err, fs.ErrNotExist) {
			return errRes("read %s: no such file or directory", a.Path), nil
		}
		if err != nil {
			return tool.Result{}, err
		}
		out, n, bad := coding.ApplyEdit(data, a.Path, a.OldString, a.NewString, a.ReplaceAll)
		if bad != nil {
			return *bad, nil
		}
		if err := sb.WriteFile(ctx, x.abs(a.Path), out); err != nil {
			return tool.Result{}, err
		}
		return tool.TextResult(fmt.Sprintf("edited %s (%d replacement(s))", a.Path, n), false), nil
	case "apply_patch":
		a, err := decode[struct {
			Patch string `json:"patch"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		ops, err := coding.ParsePatch(a.Patch)
		if err != nil {
			return errRes("apply_patch: %v", err), nil
		}
		changes, err := patchapply.Apply(ctx, instancePatchBackend{sb: sb}, ops, x.abs, x.rel)
		if err != nil {
			// ErrGone is a transport/lifecycle failure: preserve the executor's
			// recreate-and-retry path instead of presenting it as patch text.
			if errors.Is(err, ErrGone) {
				return tool.Result{}, err
			}
			return errRes("apply_patch: %v", err), nil
		}
		return tool.TextResult(coding.PatchResult(changes), false), nil
	case "list_dir":
		a, err := decode[struct {
			Path string `json:"path"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		lines, code, err := Lines(ctx, sb, "find "+ShQuote(x.abs(a.Path))+` -mindepth 1 -maxdepth 1 -printf '%y\t%s\t%f\n'`)
		if err != nil {
			return tool.Result{}, err
		}
		if code != 0 {
			return errRes("read dir: %s: no such directory", a.Path), nil
		}
		var dirs, files []string
		for _, l := range lines {
			f := strings.SplitN(l, "\t", 3)
			if len(f) != 3 {
				continue
			}
			if f[0] == "d" {
				dirs = append(dirs, f[2]+"/")
			} else {
				files = append(files, f[2]+"\t"+f[1])
			}
		}
		sort.Strings(dirs)
		sort.Strings(files)
		return tool.TextResult(joinLines(append(dirs, files...)), false), nil
	case "glob":
		a, err := decode[struct {
			Pattern string `json:"pattern"`
			Path    string `json:"path"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		base := x.abs(a.Path)
		lines, code, err := Lines(ctx, sb, "find "+ShQuote(base)+` -name .git -prune -o -type f -printf '%P\n'`)
		if err != nil {
			return tool.Result{}, err
		}
		if code != 0 {
			return errRes("glob: %s: no such directory", a.Path), nil
		}
		var out []string
		for _, l := range lines {
			if l != "" && coding.MatchGlob(a.Pattern, l) {
				out = append(out, x.rel(path.Join(base, l)))
			}
		}
		sort.Strings(out)
		if len(out) == 0 {
			return tool.TextResult("(no matches)\n", false), nil
		}
		return tool.TextResult(joinLines(out), false), nil
	case "grep":
		a, err := decode[struct {
			Pattern string `json:"pattern"`
			Path    string `json:"path"`
			Glob    string `json:"glob"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		target := "."
		if a.Path != "" {
			target = x.abs(a.Path)
			if r := x.rel(target); r != target {
				target = r
			}
		}
		lines, _, err := Lines(ctx, sb, "cd "+ShQuote(x.cfg.Workdir)+" && "+GrepCommand(a.Pattern, target, a.Glob, 201))
		if err != nil {
			return tool.Result{}, err
		}
		var out []string
		for _, l := range lines {
			if l == "" {
				continue
			}
			l = strings.TrimPrefix(l, "./")
			if len(l) > 400 {
				l = l[:400] + "..."
			}
			out = append(out, l)
		}
		if len(out) == 0 {
			return tool.TextResult("(no matches)\n", false), nil
		}
		s := joinLines(out[:min(len(out), 200)])
		if len(out) > 200 {
			s += "... [truncated at 200 results]\n"
		}
		return tool.TextResult(s, false), nil
	}
	return errRes("tool %s is not available in the %s sandbox", name, x.cfg.Driver.Name()), nil
}

// Lines runs cmd (60 s) and returns its output lines (≤4 MiB) and exit
// code.
func Lines(ctx context.Context, sb Instance, cmd string) ([]string, int, error) {
	var buf strings.Builder
	tctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	r, err := sb.Exec(tctx, cmd, "/", func(b []byte) {
		if buf.Len() < 4<<20 {
			buf.Write(b)
		}
	})
	if err != nil {
		return nil, 0, err
	}
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n"), r.ExitCode, nil
}

func joinLines(ls []string) string {
	if len(ls) == 0 {
		return ""
	}
	return strings.Join(ls, "\n") + "\n"
}
