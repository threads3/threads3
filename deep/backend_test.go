package deep_test

import (
	"context"
	"errors"
	"io/fs"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/tool"
)

func paths(fs []deep.FileInfo) []string {
	var out []string
	for _, f := range fs {
		p := f.Path
		if f.IsDir {
			p += "/"
		}
		out = append(out, p)
	}
	return out
}

// backendContract runs the protocol on a backend usable outside an agent.
func backendContract(t *testing.T, b deep.Backend) {
	t.Helper()
	if _, err := b.Read(ctx, "/missing.md"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
	for p, c := range map[string]string{"/a.md": "A", "/dir/b.md": "B", "/dir/sub/c.md": "C"} {
		if err := b.Write(ctx, p, []byte(c)); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := b.Read(ctx, "/dir/sub/c.md"); err != nil || string(data) != "C" {
		t.Fatalf("read: %q %v", data, err)
	}
	top, err := b.List(ctx, "/", false)
	if err != nil || !slices.Equal(paths(top), []string{"/a.md", "/dir/"}) {
		t.Fatalf("ls /: %v %v", paths(top), err)
	}
	all, _ := b.List(ctx, "/dir", true)
	if !slices.Equal(paths(all), []string{"/dir/b.md", "/dir/sub/c.md"}) {
		t.Fatalf("recursive: %v", paths(all))
	}
	if err := b.Delete(ctx, "/dir"); err != nil {
		t.Fatal(err)
	}
	if left, _ := b.List(ctx, "/", true); !slices.Equal(paths(left), []string{"/a.md"}) {
		t.Fatalf("after delete: %v", paths(left))
	}
}

func TestBackendsContract(t *testing.T) {
	t.Run("filesystem", func(t *testing.T) { backendContract(t, deep.FilesystemBackend(t.TempDir())) })
	t.Run("store", func(t *testing.T) { backendContract(t, deep.StoreBackend(kvstore.NewMemory(nil), nil)) })
	t.Run("composite", func(t *testing.T) {
		backendContract(t, deep.CompositeBackend(deep.FilesystemBackend(t.TempDir()),
			map[string]deep.Backend{"/dir/sub/": deep.StoreBackend(kvstore.NewMemory(nil), nil)}))
	})
}

// The Deep Agents file tools over the default StateBackend, with
// permissions: the agent edits, globs, greps and deletes; denied paths
// are refused and hidden from listings.
func TestFileToolsAndPermissions(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w1", "write_file", `{"file_path":"/work/a.go","content":"package a\nfunc A() {}\n"}`),
		call("w2", "write_file", `{"file_path":"/work/b.md","content":"notes about A"}`),
		call("w3", "write_file", `{"file_path":"/secret/key.txt","content":"x"}`),
		call("e", "edit_file", `{"file_path":"/work/a.go","old_string":"func A() {}","new_string":"func A() int { return 1 }"}`),
		call("g", "glob", `{"pattern":"**/*.go"}`),
		call("s", "grep", `{"pattern":"A","output_mode":"count"}`),
		call("l", "ls", `{"path":"/"}`),
		call("d", "delete", `{"file_path":"/work/b.md"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithPermissions(deep.Deny(deep.ReadWrite, "/secret/**")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	files := deep.Files.Get(res.State)
	if files["/work/a.go"] == nil || !strings.Contains(files["/work/a.go"].Content, "return 1") || files["/work/b.md"] != nil || files["/secret/key.txt"] != nil {
		t.Fatalf("files: %v", files)
	}
	if !strings.Contains(toolText(res, "w3"), "permission denied") {
		t.Fatalf("secret write: %q", toolText(res, "w3"))
	}
	if toolText(res, "g") != "/work/a.go" || toolText(res, "s") != "/work/a.go:1\n/work/b.md:1" {
		t.Fatalf("glob %q grep %q", toolText(res, "g"), toolText(res, "s"))
	}
	if got := toolText(res, "l"); got != "/work/" {
		t.Fatalf("ls: %q", got)
	}
	var offered []string
	for _, d := range m.Requests()[0].Tools {
		offered = append(offered, d.Name)
	}
	for _, want := range []string{"ls", "read_file", "write_file", "edit_file", "delete", "glob", "grep"} {
		if !slices.Contains(offered, want) {
			t.Errorf("%s not offered", want)
		}
	}
	if slices.Contains(offered, "execute") {
		t.Error("execute offered without an executing backend")
	}
}

func TestReadOnlyToolsAllowlist(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("x")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithFileTools("ls", "glob"))
	a.Run(ctx, "q")
	var offered []string
	for _, d := range m.Requests()[0].Tools {
		offered = append(offered, d.Name)
	}
	if slices.Contains(offered, "write_file") || !slices.Contains(offered, "read_file") || !slices.Contains(offered, "glob") {
		t.Fatalf("offered %v", offered)
	}
}

// A huge tool result is saved to /large_tool_results/ and replaced by a
// preview; the agent can read it back.
func TestLargeResultsAreOffloaded(t *testing.T) {
	big := strings.Repeat("row of data\n", 20000)
	dump := toolOf("dump", big)
	m := fake.New(fake.Config{Steps: []fake.Step{call("c1", "dump", `{}`), text("done")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithTools(dump))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "c1"); len(got) > 2000 || !strings.Contains(got, "/large_tool_results/c1") || !strings.Contains(got, "row of data") {
		t.Fatalf("offloaded result: %.300s (%d bytes)", got, len(got))
	}
	if f := deep.Files.Get(res.State)["/large_tool_results/c1"]; f == nil || f.Content != big {
		t.Fatal("full result not saved")
	}
}

func TestLocalShellBackendExecutes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash")
	}
	root := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/hello.sh","content":"echo hello from $(basename $PWD)"}`),
		call("x", "execute", `{"command":"bash hello.sh && exit 3"}`),
		text("done"),
	}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithBackend(deep.LocalShellBackend(root, sandbox.Spec{Mode: sandbox.ModeNone})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if out := toolText(res, "x"); !strings.Contains(out, "hello from") || !strings.Contains(out, "3") {
		t.Fatalf("execute: %q", out)
	}
}

// StoreBackend files outlive the thread: one agent's /memories/ is read
// back on another thread.
func TestStoreBackendOutlivesThreads(t *testing.T) {
	st := kvstore.NewMemory(nil)
	be := deep.CompositeBackend(deep.StateBackend(), map[string]deep.Backend{"/memories/": deep.StoreBackend(st, deep.PerAgent)})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/memories/prefs.md","content":"likes tea"}`), text("noted"),
		call("r", "read_file", `{"file_path":"/memories/prefs.md"}`), text("read"),
	}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(be))
	if _, err := a.Invoke(ctx, "t1", agentkit.Prompt("remember")); err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t2", agentkit.Prompt("recall"))
	if err != nil || !strings.Contains(toolText(res, "r"), "likes tea") {
		t.Fatalf("%v %q", err, toolText(res, "r"))
	}
}

func toolOf(name, out string) tool.Tool {
	return tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Description: name},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult(out, false), nil })
}

func TestFilesystemAskRule(t *testing.T) {
	for _, approve := range []bool{true, false} {
		m := fake.New(fake.Config{Steps: []fake.Step{
			call("w1", "write_file", `{"file_path":"/prod/config.yaml","content":"x: 1"}`),
			call("w2", "write_file", `{"file_path":"/tmp/scratch","content":"y"}`),
			text("done"),
		}})
		b := deep.FilesystemBackend(t.TempDir())
		a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(b),
			deep.WithPermissions(deep.AskFor([]deep.Operation{deep.OpWrite}, "/prod/**")))
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
		if err != nil || len(res.Interrupts) != 1 {
			t.Fatalf("expected one approval pause: %v %d", err, len(res.Interrupts))
		}
		res, err = a.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
			if approve {
				return agentkit.Decision{Type: agentkit.Approve}
			}
			return agentkit.Decision{Type: agentkit.Reject, Message: "not on prod"}
		}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Read(ctx, "/tmp/scratch"); err != nil || len(res.Interrupts) != 0 {
			t.Fatalf("an unmatched write must not wait: %v %d", err, len(res.Interrupts))
		}
		_, rerr := b.Read(ctx, "/prod/config.yaml")
		if approve != (rerr == nil) {
			t.Fatalf("approve=%v read err=%v (%q)", approve, rerr, toolText(res, "w1"))
		}
	}
}
