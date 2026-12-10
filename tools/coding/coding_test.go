package coding

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func ws(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("l1\nl2\nl3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "deep.go"), []byte("package sub\n// needle here\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func call(dir, input string) tool.Call {
	return tool.Call{Workdir: dir, Input: json.RawMessage(input)}
}

func get(name string) tool.Tool {
	for _, tt := range ShellTools() {
		if tt.Spec().Name == name {
			return tt
		}
	}
	return nil
}

func run(t *testing.T, name, dir, input string) tool.Result {
	t.Helper()
	tt := get(name)
	if tt == nil {
		t.Fatalf("tool %s missing", name)
	}
	res, err := tt.Execute(context.Background(), call(dir, input))
	if err != nil {
		t.Fatalf("%s execute: %v", name, err)
	}
	return res
}

func TestMatchGlobEscapedLiteralMetacharacters(t *testing.T) {
	// Permission rules are built from real workspace names. A checkout named
	// "[x]" or "a*b" must remain a literal path component instead of turning
	// into glob syntax that can broaden or disable a security rule.
	for _, tc := range []struct {
		pattern string
		path    string
		want    bool
	}{
		{`dir/\[x\]/file`, "dir/[x]/file", true},
		{`dir/\[x\]/file`, "dir/a/file", false},
		{`dir/a\*b/file`, "dir/a*b/file", true},
		{`dir/a\*b/file`, "dir/acb/file", false},
		{`dir/what\?/file`, "dir/what?/file", true},
		{`dir/what\?/file`, "dir/whatx/file", false},
	} {
		if got := MatchGlob(tc.pattern, tc.path); got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %v, want %v", tc.pattern, tc.path, got, tc.want)
		}
	}
}

func TestBash(t *testing.T) {
	dir := ws(t)
	res := run(t, "bash", dir, `{"command":"echo hi; exit 3"}`)
	if res.IsError {
		t.Fatal("non-zero exit should not be IsError")
	}
	if !strings.Contains(res.Content[0].Text, "hi") ||
		!strings.Contains(res.Content[0].Text, "exit code: 3") {
		t.Fatalf("bash out: %q", res.Content[0].Text)
	}
}

func TestBashTimeout(t *testing.T) {
	dir := ws(t)
	start := time.Now()
	res := run(t, "bash", dir, `{"command":"sleep 30","timeout":2}`)
	if !res.IsError {
		t.Fatal("timeout should be IsError")
	}
	if !strings.Contains(res.Content[0].Text, "timed out") {
		t.Fatalf("no timeout note: %q", res.Content[0].Text)
	}
	if time.Since(start) > 15*time.Second {
		t.Fatal("timeout did not kill the process")
	}
}

func TestTodoWrite(t *testing.T) {
	dir := ws(t)
	var emitted []string
	tt := get("todo_write")
	c := call(dir, `{"todos":[{"content":"a","status":"in_progress"}]}`)
	c.Emit = func(et string, d any) { emitted = append(emitted, et) }
	res, err := tt.Execute(context.Background(), c)
	if err != nil || res.IsError {
		t.Fatalf("todo: %v %v", err, res)
	}
	if len(emitted) != 1 || emitted[0] != "plan.updated" {
		t.Fatalf("emit = %v", emitted)
	}
	// bad status rejected
	res = run(t, "todo_write", dir,
		`{"todos":[{"content":"a","status":"bogus"}]}`)
	if !res.IsError {
		t.Fatal("bad status accepted")
	}
}

// A requested-but-unavailable sandbox fails closed (no trusted-local
// fallback); a nil spec means trusted-local execution.
func TestBashSandboxUnavailable(t *testing.T) {
	dir := ws(t)
	c := call(dir, `{"command":"echo hi > sb.txt"}`)
	c.Sandbox = &sandbox.Spec{
		Mode: sandbox.ModeWorkspaceWrite, Workspace: dir,
		Impl: fakeSandbox{},
	}
	res, err := get("bash").Execute(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError ||
		!strings.Contains(res.Content[0].Text, "capability_missing: sandbox unavailable") {
		t.Fatalf("want capability_missing: %v", res)
	}
	if _, err := os.Stat(filepath.Join(dir, "sb.txt")); err == nil {
		t.Fatal("command ran despite unavailable sandbox")
	}
	// nil Sandbox → trusted-local path still works.
	res = run(t, "bash", dir, `{"command":"echo plain"}`)
	if !strings.Contains(res.Content[0].Text, "plain") {
		t.Fatalf("trusted-local: %v", res)
	}
}

// With a real sandbox backend (darwin only), workspace-write mode
// executes inside the sandbox.
func TestBashSandboxedReal(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("requires sandbox-exec")
	}
	dir := ws(t)
	sb := sandbox.Default()
	if !sb.Available() {
		t.Skip("no sandbox backend")
	}
	c := call(dir, `{"command":"echo inner > sb.txt && cat sb.txt"}`)
	c.Sandbox = &sandbox.Spec{
		Mode: sandbox.ModeWorkspaceWrite, Workspace: dir, Impl: sb,
	}
	res, err := get("bash").Execute(context.Background(), c)
	if err != nil || res.IsError {
		t.Fatalf("sandboxed bash: %v %v", err, res)
	}
	if !strings.Contains(res.Content[0].Text, "inner") {
		t.Fatalf("output: %q", res.Content[0].Text)
	}
	// Escape attempt is denied by the profile.
	c2 := call(dir, `{"command":"echo x > `+
		filepath.Join(os.Getenv("HOME"), "threads3-sbtest-escape")+`"}`)
	c2.Sandbox = c.Sandbox
	if _, err = get("bash").Execute(context.Background(), c2); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(filepath.Join(os.Getenv("HOME"), "threads3-sbtest-escape"))
	if _, statErr := os.Stat(filepath.Join(os.Getenv("HOME"),
		"threads3-sbtest-escape")); statErr == nil {
		t.Fatal("escape write succeeded inside sandbox")
	}
}

type fakeSandbox struct{ available bool }

func (f fakeSandbox) Available() bool { return f.available }
func (f fakeSandbox) Wrap(ctx context.Context, s sandbox.Spec, argv []string) (*exec.Cmd, error) {
	return nil, fmt.Errorf("should not be called")
}

// A requested-but-unavailable sandbox fails closed (no trusted-local
// fallback); a nil spec means trusted-local execution.

func in(m map[string]any) string { b, _ := json.Marshal(m); return string(b) }

func TestShellTimeoutConfig(t *testing.T) {
	b := ShellToolsWith(ShellConfig{DefaultTimeout: time.Second, MaxTimeout: 2 * time.Second})[0]
	res, err := b.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"command":"sleep 5","timeout":30}`), Workdir: t.TempDir()})
	if err != nil || !res.IsError || !strings.Contains(schema.Text(res.Content), "timed out after 2s") {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestShellToolsDisableBackgroundSchema(t *testing.T) {
	spec := ShellToolsWith(ShellConfig{DisableBackground: true})[0].Spec()
	if strings.Contains(string(spec.InputSchema), "run_in_background") || strings.Contains(spec.Description, "run_in_background") {
		t.Fatal("background advertised")
	}
	res, err := ShellToolsWith(ShellConfig{DisableBackground: true})[0].Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"command":"true","run_in_background":true}`)})
	if err != nil || !res.IsError || !strings.Contains(res.Content[0].Text, "background processes unavailable") {
		t.Fatalf("res %+v err %v", res, err)
	}
}

func TestBashDoesNotHangWhenChildKeepsOutputPipeOpen(t *testing.T) {
	dir := ws(t)
	start := time.Now()
	res := run(t, "bash", dir, `{"command":"sleep 30 & echo $! > child.pid; echo done","timeout":10}`)
	if !strings.Contains(res.Content[0].Text, "done") {
		t.Fatalf("bash out: %q", res.Content[0].Text)
	}
	if elapsed := time.Since(start); elapsed > 8*time.Second {
		t.Fatalf("bash waited for detached pipe holder: %s", elapsed)
	}
	data, err := os.ReadFile(filepath.Join(dir, "child.pid"))
	if err != nil {
		t.Fatal(err)
	}
	var child int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &child); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && processAlive(child) {
		time.Sleep(20 * time.Millisecond)
	}
	if processAlive(child) {
		t.Fatalf("foreground child process %d survived shell cleanup", child)
	}
}
