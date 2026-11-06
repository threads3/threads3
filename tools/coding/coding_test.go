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

	"github.com/threads3/framework/schema"
	"time"

	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/tool"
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
	for _, tt := range Tools() {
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

func TestToolsRegistered(t *testing.T) {
	want := []string{"read_file", "write_file", "edit_file", "list_dir",
		"glob", "grep", "bash", "todo_write"}
	if got := Tools(); len(got) != len(want) {
		t.Fatalf("tools = %d", len(got))
	}
	for _, n := range want {
		if get(n) == nil {
			t.Fatalf("missing %s", n)
		}
	}
}

func TestReadFile(t *testing.T) {
	dir := ws(t)
	res := run(t, "read_file", dir, `{"path":"hello.txt"}`)
	if res.IsError {
		t.Fatalf("err: %s", res.Content[0].Text)
	}
	if !strings.Contains(res.Content[0].Text, "1\tl1") {
		t.Fatalf("numbered output: %q", res.Content[0].Text)
	}
	// offset+limit
	res = run(t, "read_file", dir, `{"path":"hello.txt","offset":2,"limit":1}`)
	if !strings.Contains(res.Content[0].Text, "l2") ||
		strings.Contains(res.Content[0].Text, "l3") {
		t.Fatalf("offset/limit: %q", res.Content[0].Text)
	}
}

func TestPathEscape(t *testing.T) {
	dir := ws(t)
	for _, p := range []string{"../x.txt", "..\\x.txt", "/etc/passwd"} {
		res := run(t, "read_file", dir,
			`{"path":"`+strings.ReplaceAll(p, `\`, `\\`)+`"}`)
		if !res.IsError {
			t.Fatalf("escape %q not rejected", p)
		}
	}
}

func TestSymlinkEscape(t *testing.T) {
	dir := ws(t)
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	os.WriteFile(secret, []byte("top secret"), 0o644)
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(secret, link); err != nil {
		t.Skip("symlink not permitted")
	}
	res := run(t, "read_file", dir, `{"path":"link.txt"}`)
	if !res.IsError {
		t.Fatal("symlink escape not rejected")
	}
}

func TestWriteAndEdit(t *testing.T) {
	dir := ws(t)
	res := run(t, "write_file", dir,
		`{"path":"a/b/new.txt","content":"hello world"}`)
	if res.IsError {
		t.Fatalf("write: %s", res.Content[0].Text)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a/b/new.txt")); string(b) != "hello world" {
		t.Fatal("content mismatch")
	}
	// edit unique
	run(t, "write_file", dir, `{"path":"e.txt","content":"foo bar foo"}`)
	res = run(t, "edit_file", dir,
		`{"path":"e.txt","old_string":"foo","new_string":"baz"}`)
	if !res.IsError {
		t.Fatal("non-unique old_string should fail")
	}
	res = run(t, "edit_file", dir,
		`{"path":"e.txt","old_string":"foo","new_string":"baz","replace_all":true}`)
	if res.IsError {
		t.Fatalf("replace_all: %s", res.Content[0].Text)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "e.txt")); string(b) != "baz bar baz" {
		t.Fatalf("content = %q", b)
	}
}

func TestListGlobGrep(t *testing.T) {
	dir := ws(t)
	res := run(t, "list_dir", dir, `{"path":"."}`)
	if !strings.Contains(res.Content[0].Text, "hello.txt") ||
		!strings.Contains(res.Content[0].Text, "sub/") {
		t.Fatalf("list: %q", res.Content[0].Text)
	}
	res = run(t, "glob", dir, `{"pattern":"**/*.go"}`)
	if !strings.Contains(res.Content[0].Text, "deep.go") {
		t.Fatalf("glob: %q", res.Content[0].Text)
	}
	res = run(t, "grep", dir, `{"pattern":"needle"}`)
	if !strings.Contains(res.Content[0].Text, "deep.go:2") {
		t.Fatalf("grep: %q", res.Content[0].Text)
	}
	// glob filter
	res = run(t, "grep", dir, `{"pattern":"needle","glob":"*.txt"}`)
	if strings.Contains(res.Content[0].Text, "deep.go") {
		t.Fatalf("glob filter ignored: %q", res.Content[0].Text)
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

// --- sandbox integration ----------------------------------------------------

type fakeSandbox struct{ available bool }

func (f fakeSandbox) Available() bool { return f.available }
func (f fakeSandbox) Wrap(ctx context.Context, s sandbox.Spec, argv []string) (*exec.Cmd, error) {
	return nil, fmt.Errorf("should not be called")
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
	res, err = get("bash").Execute(context.Background(), c2)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(filepath.Join(os.Getenv("HOME"), "threads3-sbtest-escape"))
	if _, statErr := os.Stat(filepath.Join(os.Getenv("HOME"),
		"threads3-sbtest-escape")); statErr == nil {
		t.Fatal("escape write succeeded inside sandbox")
	}
}

func TestReadFileImageBlock(t *testing.T) {
	png := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0, 0, 0, 0, 0}
	res := FormatRead(png, "shot.png", 0, 0)
	if res.IsError || len(res.Content) != 2 || res.Content[1].Type != schema.BlockImage || res.Content[1].MediaType != "image/png" {
		t.Fatalf("unexpected image read result: %+v", res)
	}
}

func TestReadFilePDFDocument(t *testing.T) {
	res := FormatRead([]byte("%PDF-1.7\n%\xe2\xe3\xcf\xd3"), "dir/report.pdf", 0, 0)
	if res.IsError || len(res.Content) != 2 || res.Content[1].Type != schema.BlockDocument || res.Content[1].Name != "report.pdf" || res.Content[1].MediaType != "application/pdf" {
		t.Fatalf("pdf read: %+v", res)
	}
}
