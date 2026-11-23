// Package remoteboxtest is the contract every remotebox.Driver passes:
// commands (output, exit code, cwd, timeout), files (nested write,
// binary-safe read, missing → fs.ErrNotExist), keepalive, kill (then
// ErrGone or a failure, never success), and the engine executor and deep
// provider on top of it.
package remoteboxtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/sandbox/remotebox"
	"github.com/threads3/threads3/tool"
)

// Run checks d's instances. workdir is a writable directory inside its
// sandboxes.
func Run(t *testing.T, d remotebox.Driver, workdir string) {
	ctx := context.Background()
	sb, err := d.Create(ctx, remotebox.CreateOptions{TTL: 10 * time.Minute, Labels: map[string]string{"threads3_test": "1"}})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	killed := false
	defer func() {
		if !killed {
			_ = sb.Kill(context.Background())
		}
	}()
	if sb.ID() == "" {
		t.Fatal("empty sandbox id")
	}
	run := func(cmd, cwd string) (string, remotebox.ExecResult) {
		t.Helper()
		var out bytes.Buffer
		r, err := sb.Exec(ctx, cmd, cwd, func(b []byte) { out.Write(b) })
		if err != nil {
			t.Fatalf("exec %q: %v", cmd, err)
		}
		return out.String(), r
	}
	if out, r := run("mkdir -p "+remotebox.ShQuote(workdir)+" && echo hello && echo oops >&2 && exit 3", "/"); r.ExitCode != 3 || !strings.Contains(out, "hello") || !strings.Contains(out, "oops") {
		t.Fatalf("exec output %q code %d", out, r.ExitCode)
	}
	if out, _ := run("pwd", workdir); strings.TrimSpace(out) != workdir {
		t.Fatalf("cwd: %q", out)
	}
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	start := time.Now()
	r, err := sb.Exec(tctx, "sleep 30", workdir, nil)
	cancel()
	if err != nil || !r.TimedOut || time.Since(start) > 20*time.Second {
		t.Fatalf("timeout: %+v %v after %s", r, err, time.Since(start))
	}
	data := []byte("line 1\nüñí\x00\xff\n")
	p := workdir + "/a/b/c.txt"
	if err := sb.WriteFile(ctx, p, data); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got, err := sb.ReadFile(ctx, p); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read back %q %v", got, err)
	}
	if out, _ := run("cat a/b/c.txt | wc -c", workdir); strings.TrimSpace(out) != "16" {
		t.Fatalf("file seen by commands: %q", out)
	}
	if _, err := sb.ReadFile(ctx, workdir+"/missing.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	if err := sb.Keepalive(ctx, 10*time.Minute); err != nil {
		t.Fatalf("keepalive: %v", err)
	}
	if err := sb.Kill(ctx); err != nil {
		t.Fatalf("kill: %v", err)
	}
	killed = true
	if _, err := sb.Exec(ctx, "true", "/", nil); err == nil {
		t.Fatal("exec after kill succeeded")
	}
	if err := sb.Kill(ctx); err != nil {
		t.Fatalf("second kill: %v", err)
	}
}

// RunExecutor drives the engine executor's tools on d.
func RunExecutor(t *testing.T, d remotebox.Driver, workdir string) {
	ctx := context.Background()
	x := remotebox.NewExecutor(remotebox.Config{Driver: d, Workdir: workdir})
	defer x.Close()
	call := func(task, name, in string) string {
		t.Helper()
		res, err := x.Execute(ctx, "s", "box", tool.Spec{Name: name}, tool.Call{TaskID: task, CallID: "c", Input: json.RawMessage(in)})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var b strings.Builder
		for _, c := range res.Content {
			b.WriteString(c.Text)
		}
		if res.IsError && name != "read_file" {
			t.Fatalf("%s(%s): %s", name, in, b.String())
		}
		return b.String()
	}
	call("t1", "write_file", `{"path":"src/main.go","content":"package main\nfunc main() {}\n"}`)
	call("t1", "edit_file", `{"path":"src/main.go","old_string":"func main() {}","new_string":"func main() { println(1) }"}`)
	if got := call("t1", "read_file", `{"path":"src/main.go"}`); !strings.Contains(got, "println(1)") {
		t.Fatalf("read_file: %q", got)
	}
	if got := call("t1", "glob", `{"pattern":"**/*.go"}`); strings.TrimSpace(got) != "src/main.go" {
		t.Fatalf("glob: %q", got)
	}
	if got := call("t1", "grep", `{"pattern":"println"}`); !strings.Contains(got, "src/main.go:2:") {
		t.Fatalf("grep: %q", got)
	}
	if got := call("t1", "list_dir", `{"path":"."}`); !strings.Contains(got, "src/") {
		t.Fatalf("list_dir: %q", got)
	}
	if got := call("t1", "bash", `{"command":"ls src && pwd"}`); !strings.Contains(got, "main.go") || !strings.Contains(got, workdir) {
		t.Fatalf("bash: %q", got)
	}
	patch, _ := json.Marshal(map[string]string{"patch": "*** Begin Patch\n*** Update File: src/main.go\n-func main() { println(1) }\n+func main() { println(2) }\n*** Add File: src/util.go\n+package main\n*** End Patch"})
	if got := call("t1", "apply_patch", string(patch)); !strings.Contains(got, "M src/main.go") || !strings.Contains(got, "A src/util.go") {
		t.Fatalf("apply_patch: %q", got)
	}
	if got := call("t1", "read_file", `{"path":"src/main.go"}`); !strings.Contains(got, "println(2)") {
		t.Fatalf("read_file after apply_patch: %q", got)
	}
	if got := call("t1", "read_file", `{"path":"src/util.go"}`); !strings.Contains(got, "package main") {
		t.Fatalf("added file: %q", got)
	}
	if got := call("t2", "read_file", `{"path":"src/main.go"}`); !strings.Contains(got, "no such file") {
		t.Fatalf("tasks share a sandbox: %q", got)
	}
	if x.Live() != 2 {
		t.Fatalf("live sandboxes: %d", x.Live())
	}
}

// RunDeep checks the deep provider on d: files, grep, windowed reads,
// execute, reopen and close.
func RunDeep(t *testing.T, d remotebox.Driver) {
	p := &remotebox.DeepProvider{Driver: d}
	ctx := context.Background()
	sb, fresh, err := p.Open(ctx, "thread-1")
	if err != nil || !fresh {
		t.Fatal(err, fresh)
	}
	defer p.Close(context.Background(), "thread-1")
	if _, err := sb.Read(ctx, "/nope.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
	if err := sb.Write(ctx, "/src/x.go", []byte("a\nneedle\nc\n")); err != nil {
		t.Fatal(err)
	}
	ms, err := sb.(deep.Grepper).Grep(ctx, deep.GrepQuery{Pattern: "need+le", Dir: "/"})
	if err != nil || len(ms) != 1 || ms[0].Path != "/src/x.go" || ms[0].Line != 2 {
		t.Fatalf("grep: %+v %v", ms, err)
	}
	ls, err := sb.(deep.LineReader).ReadLines(ctx, "/src/x.go", 2, 2)
	if err != nil || ls.Total != 4 || len(ls.Lines) != 2 || ls.Lines[0] != "needle" {
		t.Fatalf("lines: %+v %v", ls, err)
	}
	files, err := sb.List(ctx, "/", true)
	if err != nil || len(files) != 1 || files[0].Path != "/src/x.go" || files[0].Size != 11 {
		t.Fatalf("list: %+v %v", files, err)
	}
	res, err := sb.Execute(ctx, "cat src/x.go | wc -l", time.Minute)
	if err != nil || strings.TrimSpace(res.Output) != "3" {
		t.Fatalf("execute: %+v %v", res, err)
	}
	if err := sb.Delete(ctx, "/"); err == nil {
		t.Fatal("deleted the root")
	}
	if err := sb.Delete(ctx, "/src"); err != nil {
		t.Fatal(err)
	}
	if _, fresh, _ := p.Open(ctx, "thread-1"); fresh {
		t.Fatal("reopen created a new sandbox")
	}
	p.Close(ctx, "thread-1")
	if _, fresh, _ := p.Open(ctx, "thread-1"); !fresh {
		t.Fatal("closed sandbox reused")
	}
}

// Shell runs cmd with bash in a directory standing in for a sandbox's
// "/" (fake provider servers in tests): quoted absolute /home/ paths and
// cwd map under root, root is cut from the output. A timeout kills it
// (timedOut).
func Shell(root, cmd, cwd string, timeout time.Duration) (out string, code int, timedOut bool) {
	if timeout <= 0 {
		timeout = time.Hour
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd = strings.ReplaceAll(cmd, "'/home/", "'"+root+"/home/")
	c := exec.CommandContext(ctx, "bash", "-c", cmd)
	c.Dir = root + cwd
	var buf bytes.Buffer
	c.Stdout, c.Stderr = &buf, &buf
	err := c.Run()
	out = strings.ReplaceAll(buf.String(), root, "")
	if ctx.Err() != nil {
		return out, 137, true
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return out, ee.ExitCode(), false
	}
	if err != nil {
		return err.Error(), 127, false
	}
	return out, 0, false
}
