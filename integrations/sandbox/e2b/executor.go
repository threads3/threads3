package e2b

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// Environment is the agent.Definition.Environment that selects E2B;
// "e2b:net" also allows the sandbox to reach the internet.
const (
	Environment    = "e2b"
	EnvironmentNet = "e2b:net"
)

// IsEnvironment reports whether env selects an E2B sandbox.
func IsEnvironment(env string) bool { return env == Environment || env == EnvironmentNet }

// Tools are the coding tools that run inside the sandbox.
var Tools = []string{"bash", "read_file", "write_file", "edit_file", "list_dir", "glob", "grep", "todo_write"}

// Config configures an Executor.
type Config struct {
	Client   *Client
	Template string        // E2B template (default "base")
	Idle     time.Duration // kill a task's sandbox after this idle time (default 10m)
	Max      int           // concurrently live sandboxes (default 20)
	Workdir  string        // working directory in the sandbox (default /home/user/workspace)
	Log      *slog.Logger
}

// Executor implements runtime.RemoteExecutor: each (scope, task,
// environment) gets its own sandbox, so sessions never see each other's
// files and a runaway command only burns its own microVM.
type Executor struct {
	cfg    Config
	mu     sync.Mutex
	boxes  map[string]*box
	stop   chan struct{}
	closed bool
}

type box struct {
	mu       sync.Mutex // serializes creation and calls of one task
	sb       *Sandbox
	last     time.Time
	extended time.Time
	busy     int
}

// New returns an executor and starts its idle reaper.
func New(cfg Config) *Executor {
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

// Handles implements runtime.RemoteExecutor.
func (x *Executor) Handles(name string) bool {
	for _, t := range Tools {
		if t == name {
			return true
		}
	}
	return false
}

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
			_ = x.cfg.Client.Kill(ctx, b.sb.ID)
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
			x.reapOnce(time.Now())
		}
	}
}

func (x *Executor) reapOnce(now time.Time) {
	var kill []*Sandbox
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
		if err := x.cfg.Client.Kill(ctx, sb.ID); err != nil {
			x.cfg.Log.Warn("e2b: kill idle sandbox", "sandbox", sb.ID, "err", err)
		}
		cancel()
	}
}

// acquire returns the task's box (busy-marked) or an error result.
func (x *Executor) acquire(key string) (*box, *tool.Result) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		r := tool.TextResult("capability_missing: the E2B executor is shut down", true)
		return nil, &r
	}
	b := x.boxes[key]
	if b == nil {
		if len(x.boxes) >= x.cfg.Max {
			r := tool.TextResult(fmt.Sprintf("capability_missing: all %d E2B sandboxes are in use; try again shortly", x.cfg.Max), true)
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
		sb, err := x.cfg.Client.Create(ctx, CreateOptions{Template: x.cfg.Template, TTL: x.ttl(), Internet: env == EnvironmentNet,
			Metadata: map[string]string{"threads3_scope": scope, "threads3_task": task}})
		if err != nil {
			return err
		}
		if _, err := x.cfg.Client.Exec(ctx, sb, "mkdir -p "+shQuote(x.cfg.Workdir), "/", nil); err != nil {
			_ = x.cfg.Client.Kill(context.Background(), sb.ID)
			return err
		}
		b.sb, b.extended = sb, time.Now()
		return nil
	}
	if time.Since(b.extended) > time.Minute {
		if err := x.cfg.Client.SetTimeout(ctx, b.sb.ID, x.ttl()); err != nil {
			return err
		}
		b.extended = time.Now()
	}
	return nil
}

// Execute implements runtime.RemoteExecutor.
func (x *Executor) Execute(ctx context.Context, scope, env string, spec tool.Spec, c tool.Call) (tool.Result, error) {
	if spec.Name == "todo_write" { // pure plan bookkeeping: nothing to run remotely
		for _, t := range coding.Tools() {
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
	note := ""
	for attempt := 0; ; attempt++ {
		if err := x.ensure(ctx, b, scope, task, env); err != nil {
			x.release(key, b, true)
			return tool.TextResult("capability_missing: E2B sandbox unavailable: "+err.Error(), true), nil
		}
		res, err := x.run(ctx, b.sb, spec.Name, c)
		if err != nil && NotFound(err) && attempt == 0 {
			// expired or killed underneath us: start over once in a fresh sandbox
			b.sb = nil
			note = "[the E2B sandbox had expired and was recreated; files from earlier calls are gone]\n"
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

func shQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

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

func errRes(format string, a ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, a...), true)
}

func decode[T any](c tool.Call) (T, error) {
	var v T
	err := json.Unmarshal(c.Input, &v)
	return v, err
}

// run executes one tool in sb; transport errors are returned as errors
// (NotFound triggers a sandbox restart), tool failures as error results.
func (x *Executor) run(ctx context.Context, sb *Sandbox, name string, c tool.Call) (tool.Result, error) {
	cl := x.cfg.Client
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
			return errRes("run_in_background is not available in the E2B sandbox; run the command in the foreground (or start it with nohup … & and poll its output file)"), nil
		}
		timeout := time.Duration(a.Timeout) * time.Second
		if timeout <= 0 {
			timeout = coding.BashDefaultTimeout
		}
		if timeout > coding.BashMaxTimeout {
			timeout = coding.BashMaxTimeout
		}
		tctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		emit := c.Emit
		if emit == nil {
			emit = func(string, any) {}
		}
		out := coding.NewOutputStream(c.CallID, emit)
		defer out.Close()
		r, err := cl.Exec(tctx, sb, a.Command, x.cfg.Workdir, func(b []byte) { _, _ = out.Write(b) })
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
		data, err := cl.ReadFile(ctx, sb, x.abs(a.Path))
		if err != nil {
			if fileMissing(err) {
				return errRes("read %s: no such file or directory", a.Path), nil
			}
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
		if err := cl.WriteFile(ctx, sb, x.abs(a.Path), []byte(a.Content)); err != nil {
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
		data, err := cl.ReadFile(ctx, sb, x.abs(a.Path))
		if err != nil {
			if fileMissing(err) {
				return errRes("read %s: no such file or directory", a.Path), nil
			}
			return tool.Result{}, err
		}
		out, n, bad := coding.ApplyEdit(data, a.Path, a.OldString, a.NewString, a.ReplaceAll)
		if bad != nil {
			return *bad, nil
		}
		if err := cl.WriteFile(ctx, sb, x.abs(a.Path), out); err != nil {
			return tool.Result{}, err
		}
		return tool.TextResult(fmt.Sprintf("edited %s (%d replacement(s))", a.Path, n), false), nil
	case "list_dir":
		a, err := decode[struct {
			Path string `json:"path"`
		}](c)
		if err != nil {
			return errRes("bad input: %v", err), nil
		}
		lines, code, err := x.lines(ctx, sb, "find "+shQuote(x.abs(a.Path))+` -mindepth 1 -maxdepth 1 -printf '%y\t%s\t%f\n'`)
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
		lines, code, err := x.lines(ctx, sb, "find "+shQuote(base)+` -name .git -prune -o -type f -printf '%P\n'`)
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
		cmd := "cd " + shQuote(x.cfg.Workdir) + " && grep -rnIP --exclude-dir=.git --exclude-dir=node_modules --exclude-dir=.threads3"
		if a.Glob != "" {
			cmd += " --include=" + shQuote(a.Glob)
		}
		target := "."
		if a.Path != "" {
			target = x.abs(a.Path)
			if r := x.rel(target); r != target {
				target = r
			}
		}
		cmd += " -e " + shQuote(a.Pattern) + " -- " + shQuote(target) + " | head -n 201"
		lines, _, err := x.lines(ctx, sb, cmd)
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
	return errRes("tool %s is not available in the E2B sandbox", name), nil
}

func (x *Executor) lines(ctx context.Context, sb *Sandbox, cmd string) ([]string, int, error) {
	var buf strings.Builder
	tctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	r, err := x.cfg.Client.Exec(tctx, sb, cmd, "/", func(b []byte) {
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

func fileMissing(err error) bool {
	ae, ok := err.(*APIError)
	return ok && (ae.Status == 404 || ae.Status == 400) && !strings.Contains(strings.ToLower(ae.Message), "sandbox")
}
