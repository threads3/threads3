package deep_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

func cWS(t *testing.T) string {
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

func cCall(dir, input string) tool.Call {
	return tool.Call{Workdir: dir, Input: json.RawMessage(input)}
}

func cGet(name string) tool.Tool {
	for _, tt := range deep.CodingTools() {
		if tt.Spec().Name == name {
			return tt
		}
	}
	return nil
}

func cRun(t *testing.T, name, dir, input string) tool.Result {
	t.Helper()
	tt := cGet(name)
	if tt == nil {
		t.Fatalf("tool %s missing", name)
	}
	res, err := tt.Execute(context.Background(), cCall(dir, input))
	if err != nil {
		t.Fatalf("%s execute: %v", name, err)
	}
	return res
}

func TestToolsRegistered(t *testing.T) {
	want := []string{"read_file", "write_file", "edit_file", "apply_patch", "list_dir",
		"glob", "grep", "bash", "todo_write"}
	if got := deep.CodingTools(); len(got) != len(want) {
		t.Fatalf("tools = %d", len(got))
	}
	for _, n := range want {
		if cGet(n) == nil {
			t.Fatalf("missing %s", n)
		}
	}
}

func TestApplyPatchTool(t *testing.T) {
	dir := cWS(t)
	in := func(p string) string { b, _ := json.Marshal(map[string]string{"patch": p}); return string(b) }
	res := cRun(t, "apply_patch", dir, in("*** Begin Patch\n*** Update File: hello.txt\n l1\n-l2\n+L2\n l3\n*** Add File: sub/new.go\n+package sub\n*** Delete File: sub/deep.go\n*** End Patch"))
	if res.IsError || res.Content[0].Text != "applied patch:\nM hello.txt\nA sub/new.go\nD sub/deep.go" {
		t.Fatalf("%+v", res)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "hello.txt")); string(b) != "l1\nL2\nl3\n" {
		t.Fatalf("hello.txt = %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "sub/new.go")); string(b) != "package sub\n" {
		t.Fatalf("new.go = %q", b)
	}
	if _, err := os.Stat(filepath.Join(dir, "sub/deep.go")); !os.IsNotExist(err) {
		t.Fatal("deep.go not deleted")
	}
	// all or nothing: the second file's hunk fails, the first stays untouched
	res = cRun(t, "apply_patch", dir, in("*** Begin Patch\n*** Update File: hello.txt\n-l1\n+X\n*** Update File: sub/new.go\n-nope\n+x\n*** End Patch"))
	if !res.IsError || !strings.Contains(res.Content[0].Text, "nothing was changed") {
		t.Fatalf("%+v", res)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "hello.txt")); string(b) != "l1\nL2\nl3\n" {
		t.Fatalf("partially applied: %q", b)
	}
	// paths stay confined to the workspace
	for _, p := range []string{"../escape.txt", "/etc/hosts"} {
		res = cRun(t, "apply_patch", dir, in("*** Begin Patch\n*** Add File: "+p+"\n+x\n*** End Patch"))
		if !res.IsError {
			t.Fatalf("%s: escape accepted: %+v", p, res)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "escape.txt")); err == nil {
		t.Fatal("wrote outside the workspace")
	}
}

func TestReadFile(t *testing.T) {
	dir := cWS(t)
	res := cRun(t, "read_file", dir, `{"path":"hello.txt"}`)
	if res.IsError {
		t.Fatalf("err: %s", res.Content[0].Text)
	}
	if !strings.Contains(res.Content[0].Text, "1\tl1") {
		t.Fatalf("numbered output: %q", res.Content[0].Text)
	}
	// offset+limit
	res = cRun(t, "read_file", dir, `{"path":"hello.txt","offset":2,"limit":1}`)
	if !strings.Contains(res.Content[0].Text, "l2") ||
		strings.Contains(res.Content[0].Text, "l3") {
		t.Fatalf("offset/limit: %q", res.Content[0].Text)
	}
}

func TestPathEscape(t *testing.T) {
	dir := cWS(t)
	for _, p := range []string{"../x.txt", "..\\x.txt", "/etc/passwd"} {
		res := cRun(t, "read_file", dir,
			`{"path":"`+strings.ReplaceAll(p, `\`, `\\`)+`"}`)
		if !res.IsError {
			t.Fatalf("escape %q not rejected", p)
		}
	}
}

func TestSymlinkEscape(t *testing.T) {
	dir := cWS(t)
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	os.WriteFile(secret, []byte("top secret"), 0o644)
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(secret, link); err != nil {
		t.Skip("symlink not permitted")
	}
	res := cRun(t, "read_file", dir, `{"path":"link.txt"}`)
	if !res.IsError {
		t.Fatal("symlink escape not rejected")
	}
}

func TestWriteAndEdit(t *testing.T) {
	dir := cWS(t)
	res := cRun(t, "write_file", dir,
		`{"path":"a/b/new.txt","content":"hello world"}`)
	if res.IsError {
		t.Fatalf("write: %s", res.Content[0].Text)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a/b/new.txt")); string(b) != "hello world" {
		t.Fatal("content mismatch")
	}
	// edit unique
	cRun(t, "write_file", dir, `{"path":"e.txt","content":"foo bar foo"}`)
	res = cRun(t, "edit_file", dir,
		`{"path":"e.txt","old_string":"foo","new_string":"baz"}`)
	if !res.IsError {
		t.Fatal("non-unique old_string should fail")
	}
	res = cRun(t, "edit_file", dir,
		`{"path":"e.txt","old_string":"foo","new_string":"baz","replace_all":true}`)
	if res.IsError {
		t.Fatalf("replace_all: %s", res.Content[0].Text)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "e.txt")); string(b) != "baz bar baz" {
		t.Fatalf("content = %q", b)
	}
}

func TestListGlobGrep(t *testing.T) {
	dir := cWS(t)
	res := cRun(t, "list_dir", dir, `{"path":"."}`)
	if !strings.Contains(res.Content[0].Text, "hello.txt") ||
		!strings.Contains(res.Content[0].Text, "sub/") {
		t.Fatalf("list: %q", res.Content[0].Text)
	}
	res = cRun(t, "glob", dir, `{"pattern":"**/*.go"}`)
	if !strings.Contains(res.Content[0].Text, "deep.go") {
		t.Fatalf("glob: %q", res.Content[0].Text)
	}
	res = cRun(t, "grep", dir, `{"pattern":"needle"}`)
	if !strings.Contains(res.Content[0].Text, "deep.go:2") {
		t.Fatalf("grep: %q", res.Content[0].Text)
	}
	// glob filter
	res = cRun(t, "grep", dir, `{"pattern":"needle","glob":"*.txt"}`)
	if strings.Contains(res.Content[0].Text, "deep.go") {
		t.Fatalf("glob filter ignored: %q", res.Content[0].Text)
	}
}

func TestReadFileImageBlock(t *testing.T) {
	png := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0, 0, 0, 0, 0}
	res := coding.FormatRead(png, "shot.png", 0, 0)
	if res.IsError || len(res.Content) != 2 || res.Content[1].Type != schema.BlockImage || res.Content[1].MediaType != "image/png" {
		t.Fatalf("unexpected image read result: %+v", res)
	}
}

func TestReadFilePDFDocument(t *testing.T) {
	res := coding.FormatRead([]byte("%PDF-1.7\n%\xe2\xe3\xcf\xd3"), "dir/report.pdf", 0, 0)
	if res.IsError || len(res.Content) != 2 || res.Content[1].Type != schema.BlockDocument || res.Content[1].Name != "report.pdf" || res.Content[1].MediaType != "application/pdf" {
		t.Fatalf("pdf read: %+v", res)
	}
}

// The coding dialect's path arguments are the working directory's: no
// schema asks for an absolute path or defaults to "/" (models then write
// "/src/a.go" for the repository's src/a.go).
func TestCodingToolSchemasSayWorkdirRelative(t *testing.T) {
	for _, tl := range deep.CodingFileTools() {
		var s struct {
			Properties map[string]struct {
				Description string `json:"description"`
			} `json:"properties"`
		}
		sp := tl.Spec()
		if err := json.Unmarshal(sp.InputSchema, &s); err != nil {
			t.Fatal(err)
		}
		p, ok := s.Properties["path"]
		if !ok {
			continue
		}
		if !strings.Contains(p.Description, "relative to the working directory") || strings.Contains(p.Description, "default /)") {
			t.Errorf("%s path: %q", sp.Name, p.Description)
		}
	}
}
