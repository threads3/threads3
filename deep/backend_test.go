package deep_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/backend/backendtest"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

// Every backend usable outside an agent passes the exported contract.
func TestBackendsContract(t *testing.T) {
	t.Run("filesystem", func(t *testing.T) {
		backendtest.Run(t, func(t *testing.T) backend.Backend { return deep.FilesystemBackend(t.TempDir()) })
	})
	t.Run("store", func(t *testing.T) {
		backendtest.Run(t, func(t *testing.T) backend.Backend { return deep.StoreBackend(kv.NewMemory(nil), nil) })
	})
	t.Run("composite", func(t *testing.T) {
		backendtest.Run(t, func(t *testing.T) backend.Backend {
			return deep.CompositeBackend(deep.FilesystemBackend(t.TempDir()),
				map[string]deep.Backend{"/dir/sub/": deep.StoreBackend(kv.NewMemory(nil), nil)})
		})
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithPermissions(deep.Deny(deep.ReadWrite, "/secret/**")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	files := deep.Files.Get(entries)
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

type rollbackFailBackend struct{ err error }

func (b rollbackFailBackend) Read(context.Context, string) ([]byte, error) {
	return nil, fs.ErrNotExist
}
func (b rollbackFailBackend) Write(context.Context, string, []byte) error { return b.err }
func (b rollbackFailBackend) Delete(context.Context, string) error        { return nil }
func (b rollbackFailBackend) List(context.Context, string, bool) ([]backend.FileInfo, error) {
	return nil, nil
}

// A rollback delete over StateBackend must commit even though the file did
// not exist in the pre-call projection: state writes are append-only entries,
// so the delete has to queue a tombstone after the addition it compensates.
func TestApplyPatchStateBackendRollbackDeletesCommittedAddition(t *testing.T) {
	injected := errors.New("injected remote write failure")
	patch := `*** Begin Patch
*** Add File: state/new.txt
+new
*** Add File: fail/boom.txt
+boom
*** End Patch`
	input, err := json.Marshal(map[string]string{"patch": patch})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("p1", "apply_patch", string(input)),
		text("done"),
	}})
	be := deep.CompositeBackend(deep.StateBackend(), map[string]deep.Backend{
		"/fail/": rollbackFailBackend{err: injected},
	})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(be), deep.WithFileTools(deep.ToolApplyPatch))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	text := toolText(res, "p1")
	if !strings.Contains(text, "rolled back the whole patch") || !strings.Contains(text, injected.Error()) {
		t.Fatalf("apply_patch result %q", text)
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if f := deep.Files.Get(entries)["/state/new.txt"]; f != nil {
		t.Fatalf("rolled-back addition committed: %#v", f)
	}
}

func TestReadOnlyToolsAllowlist(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("x")}})
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithFileTools("ls", "glob"))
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
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithTools(dump))
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "c1"); len(got) > 2000 || !strings.Contains(got, "/large_tool_results/c1") || !strings.Contains(got, "row of data") {
		t.Fatalf("offloaded result: %.300s (%d bytes)", got, len(got))
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if f := deep.Files.Get(entries)["/large_tool_results/c1"]; f == nil || f.Content != big {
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
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithBackend(deep.LocalShellBackend(root, sandbox.Spec{Mode: sandbox.ModeNone})))
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if out := toolText(res, "x"); !strings.Contains(out, "hello from") || !strings.Contains(out, "3") {
		t.Fatalf("execute: %q", out)
	}

	// the output streams live as tool.output events; read_file windows
	// a large file through the backend
	var lines strings.Builder
	for i := range 5000 {
		fmt.Fprintf(&lines, "line %d\n", i+1)
	}
	if err := os.WriteFile(filepath.Join(root, "big.log"), []byte(lines.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	m = fake.New(fake.Config{Steps: []fake.Step{
		call("x", "execute", `{"command":"echo streamed; sleep 0.6"}`),
		call("r", "read_file", `{"file_path":"/big.log","offset":4999,"limit":5}`),
		text("done"),
	}})
	a, _ = deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithBackend(deep.LocalShellBackend(root, sandbox.Spec{Mode: sandbox.ModeNone})))
	var live bool
	for ev, err := range a.Stream(ctx, "t2", deep.Prompt("go")) {
		if err != nil {
			t.Fatal(err)
		}
		live = live || (ev.Kind == deep.EventCustom && strings.Contains(string(ev.Custom), "tool.output") && strings.Contains(string(ev.Custom), "streamed"))
	}
	entries, err := a.Entries(ctx, "t2")
	if err != nil {
		t.Fatal(err)
	}
	view, err := log.BuildView(entries)
	if err != nil {
		t.Fatal(err)
	}
	res = &agent.Result{Messages: view.Messages}
	if out := toolText(res, "r"); !live || !strings.Contains(out, "  4999\tline 4999") || !strings.Contains(out, "  5001\t") || strings.Contains(out, "line 4998") {
		t.Fatalf("live %v, read: %q", live, out)
	}
}

// StoreBackend files outlive the thread: one agent's /memories/ is read
// back on another thread.
func TestStoreBackendOutlivesThreads(t *testing.T) {
	st := kv.NewMemory(nil)
	be := deep.CompositeBackend(deep.StateBackend(), map[string]deep.Backend{"/memories/": deep.StoreBackend(st, deep.PerAgent)})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/memories/prefs.md","content":"likes tea"}`), text("noted"),
		call("r", "read_file", `{"file_path":"/memories/prefs.md"}`), text("read"),
	}})
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(be))
	if _, err := a.Invoke(ctx, "t1", deep.Prompt("remember")); err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t2", deep.Prompt("recall"))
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
		a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(b),
			deep.WithPermissions(deep.AskFor([]deep.Operation{deep.OpWrite}, "/prod/**")))
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
		if err != nil || len(res.Pending) != 1 {
			t.Fatalf("expected one approval pause: %v %d", err, len(res.Pending))
		}
		res, err = a.Resume(ctx, "t", deep.Decide(res, func(deep.ApprovalRequest) deep.Decision {
			if approve {
				return deep.Decision{Type: deep.Approve}
			}
			return deep.Decision{Type: deep.Reject, Message: "not on prod"}
		}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Read(ctx, "/tmp/scratch"); err != nil || len(res.Pending) != 0 {
			t.Fatalf("an unmatched write must not wait: %v %d", err, len(res.Pending))
		}
		_, rerr := b.Read(ctx, "/prod/config.yaml")
		if approve != (rerr == nil) {
			t.Fatalf("approve=%v read err=%v (%q)", approve, rerr, toolText(res, "w1"))
		}
	}
}

// grepBackend searches itself and records it.
type grepBackend struct {
	deep.Backend
	queries []deep.GrepQuery
}

func (g *grepBackend) Grep(_ context.Context, q deep.GrepQuery) ([]deep.GrepMatch, error) {
	g.queries = append(g.queries, q)
	return []deep.GrepMatch{{Path: "/b.go", Line: 2, Text: "needle"}, {Path: "/a.go", Line: 1, Text: "needle"},
		{Path: "/node_modules/x.go", Line: 1, Text: "needle"}}, nil
}

// grep skips dependency directories, delegates to a searching backend
// (also through a composite route) and caps long outputs.
func TestGrepIgnoresDelegatesAndCaps(t *testing.T) {
	mem := deep.FilesystemBackend(t.TempDir())
	ctx := context.Background()
	for _, p := range []string{"/src/a.go", "/node_modules/dep/x.go", "/.git/HEAD"} {
		if err := mem.Write(ctx, p, []byte("needle\n")); err != nil {
			t.Fatal(err)
		}
	}
	var many strings.Builder
	for range 600 {
		many.WriteString("needle\n")
	}
	_ = mem.Write(ctx, "/src/many.txt", []byte(many.String()))
	gb := &grepBackend{Backend: deep.StoreBackend(kv.NewMemory(nil), deep.PerAgent)}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("g1", "grep", `{"pattern":"needle"}`),
		call("g2", "grep", `{"pattern":"needle","path":"/node_modules"}`),
		call("g3", "grep", `{"pattern":"needle","output_mode":"content","path":"/src"}`),
		call("g4", "grep", `{"pattern":"needle","path":"/remote"}`),
		call("gl", "glob", `{"pattern":"**/*.go"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithBackend(deep.CompositeBackend(mem, map[string]deep.Backend{"/remote/": gb})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "g1"); got != "/src/a.go\n/src/many.txt" {
		t.Fatalf("ignored dirs: %q", got)
	}
	if got := toolText(res, "g2"); got != "/node_modules/dep/x.go" {
		t.Fatalf("searching an ignored dir directly: %q", got)
	}
	if got := toolText(res, "g3"); strings.Count(got, "\n") != 500 || !strings.Contains(got, "… 101 more matching lines") {
		t.Fatalf("cap: %d lines, tail %q", strings.Count(got, "\n"), got[len(got)-80:])
	}
	if got := toolText(res, "g4"); got != "/a.go\n/b.go" || len(gb.queries) != 1 || gb.queries[0].Dir != "/remote" {
		t.Fatalf("delegated: %q %+v", got, gb.queries)
	}
	if got := toolText(res, "gl"); got != "/src/a.go" {
		t.Fatalf("glob: %q", got)
	}
}

// Two changes of one file in the same turn: the second is refused (they
// would run in parallel and one would be lost); the next turn may retry.
func TestSameTurnWritesOfOneFile(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "w1", ToolName: "write_file", Input: json.RawMessage(`{"file_path":"/a.md","content":"one"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "w2", ToolName: "edit_file", Input: json.RawMessage(`{"file_path":"a.md","old_string":"one","new_string":"two"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "w3", ToolName: "write_file", Input: json.RawMessage(`{"file_path":"/b.md","content":"b"}`)},
		}}},
		call("w4", "edit_file", `{"file_path":"/a.md","old_string":"one","new_string":"two"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "w2"), "also changed by call w1") || strings.Contains(toolText(res, "w3"), "also changed") {
		t.Fatalf("w2 %q w3 %q", toolText(res, "w2"), toolText(res, "w3"))
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if got := deep.Files.Get(entries)["/a.md"]; got == nil || got.Content != "two" {
		t.Fatalf("a.md: %+v", got)
	}
}

// A summary keeps its sources: the folded messages are written to
// /conversation_history/ and the summary message points there.
func TestSummaryArchivesHistory(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("first done"), text("SUMMARY"), text("second done")}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 50, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("the first task: remember the codeword ZEBRA")); err != nil {
		t.Fatal(err)
	}
	_, err = a.Invoke(ctx, "t", deep.Prompt(strings.Repeat("now the second task, a long one. ", 4)))
	if err != nil {
		t.Fatal(err)
	}
	var archived string
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	for p, f := range deep.Files.Get(entries) {
		if strings.HasPrefix(p, "/conversation_history/") && f != nil {
			archived = p
			if !strings.Contains(f.Content, "ZEBRA") || !strings.Contains(f.Content, "first done") {
				t.Fatalf("archive %s: %q", p, f.Content)
			}
		}
	}
	reqs := m.Requests()
	last := reqs[len(reqs)-1]
	if archived == "" || !strings.Contains(last.Messages[0].Content[0].Text, "SUMMARY") || !strings.Contains(last.Messages[0].Content[0].Text, archived) {
		t.Fatalf("archive %q, first request message %+v", archived, last.Messages[0])
	}
}

// DialectCoding offers the same tools under the engine's coding names.
func TestCodingDialect(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"path":"/a.md","content":"hi"}`),
		call("l", "list_dir", `{"path":"/"}`),
		call("r", "read_file", `{"path":"/a.md"}`),
		text("ok"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithFileToolDialect(deep.DialectCoding))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "r"), "hi") || !strings.HasPrefix(toolText(res, "l"), "a.md\t") {
		t.Fatalf("read %q ls %q", toolText(res, "r"), toolText(res, "l"))
	}
	var names []string
	for _, d := range m.Requests()[0].Tools {
		names = append(names, d.Name)
	}
	if slices.Contains(names, "ls") || !slices.Contains(names, "list_dir") {
		t.Fatalf("tools: %v", names)
	}
}

// The unified file tools over the engine's workspace backend, in the
// coding dialect: relative paths land in the workdir.
func TestWorkspaceBackendCodingDialect(t *testing.T) {
	dir := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"path":"src/a.go","content":"package a"}`),
		call("g", "grep", `{"pattern":"package"}`),
		call("b", "glob", `{"pattern":"*.go","path":"src"}`),
		text("ok"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithFileToolDialect(deep.DialectCoding),
		deep.WithBackend(coding.Workspace()), deep.WithAgentOptions(func(c *agent.Config) { c.Workdir = dir }))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "src", "a.go")); err != nil || string(b) != "package a" {
		t.Fatalf("file on disk: %q %v (%q)", b, err, toolText(res, "w"))
	}
	if got := toolText(res, "g"); got != "src/a.go:1:package a" {
		t.Fatalf("grep: %q", got)
	}
	if got := toolText(res, "b"); got != "src/a.go" {
		t.Fatalf("glob: %q", got)
	}
}

func TestWorkdirInheritedBySubAgents(t *testing.T) {
	dir := t.TempDir()
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"path":"child/out.txt","content":"ok"}`),
		text("child done"),
	}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t", "task", `{"description":"write","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithFileToolDialect(deep.DialectCoding),
		deep.WithBackend(coding.Workspace()), deep.WithWorkdir(dir),
		deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "writes", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "child", "out.txt")); err != nil || string(b) != "ok" {
		t.Fatalf("child file on disk: %q %v", b, err)
	}
}

func TestShellRulesCompilePermissions(t *testing.T) {
	r, skipped := deep.ShellRules([]deep.Permission{
		deep.Allow(deep.Read, "/secrets/public/**"),
		deep.Deny(deep.ReadWrite, "/secrets/**"),
		deep.AskFor(deep.Write, "/config.yaml"),
		deep.Deny(deep.Read, "/**/*.pem"),
		deep.Allow(deep.Read, "/secrets/late/**"),
	})
	if !slices.Equal(r.DenyRead, []string{"/secrets"}) || !slices.Equal(r.AllowRead, []string{"/secrets/public"}) ||
		!slices.Equal(r.DenyWrite, []string{"/secrets", "/config.yaml"}) || !slices.Equal(skipped, []string{"/**/*.pem"}) {
		t.Fatalf("%+v skipped %v", r, skipped)
	}
}

func TestShellRulesDoesNotExposeDeniedDescendantsThroughAllowExceptions(t *testing.T) {
	// An exact directory allow covers only the directory in file-tool
	// permission semantics. It must not become an OS bind exception, because
	// re-binding that directory would expose all children to the shell.
	r, _ := deep.ShellRules([]deep.Permission{
		deep.Allow(deep.Read, "/secrets/public"),
		deep.Deny(deep.Read, "/secrets/**"),
	})
	if len(r.AllowRead) != 0 {
		t.Fatalf("exact directory allow became a subtree shell exception: %+v", r)
	}

	// A restrictive child that precedes a recursive allow still wins in
	// first-match file permissions. Re-binding the allowed parent in the shell
	// would expose that child, so the exception must be suppressed fail-closed.
	r, _ = deep.ShellRules([]deep.Permission{
		deep.Deny(deep.Read, "/secrets/public/protected/**"),
		deep.Allow(deep.Read, "/secrets/public/**"),
		deep.Deny(deep.Read, "/secrets/**"),
	})
	if len(r.AllowRead) != 0 {
		t.Fatalf("overlapping recursive allow became a shell exception: %+v", r)
	}
}

func TestShellRulesWriteOnlyRulesDoNotBlockReadExceptions(t *testing.T) {
	// A write-only child restriction does not change read permission. It must
	// not suppress a recursive read exception that is still needed inside the
	// later denied parent.
	r, _ := deep.ShellRules([]deep.Permission{
		deep.Deny(deep.Write, "/secrets/public/protected/**"),
		deep.Allow(deep.Read, "/secrets/public/**"),
		deep.Deny(deep.Read, "/secrets/**"),
	})
	if !slices.Equal(r.AllowRead, []string{"/secrets/public"}) {
		t.Fatalf("write-only restriction suppressed read exception: %+v", r)
	}

	// The same operation scoping applies to wildcard rules that cannot be
	// compiled into the shell sandbox.
	r, _ = deep.ShellRules([]deep.Permission{
		deep.Deny(deep.Write, "/**/*.pem"),
		deep.Allow(deep.Read, "/secrets/public/**"),
		deep.Deny(deep.Read, "/secrets/**"),
	})
	if !slices.Equal(r.AllowRead, []string{"/secrets/public"}) {
		t.Fatalf("write-only glob suppressed read exception: %+v", r)
	}
}

func TestShellRulesDecodeEscapedLiteralMetacharacters(t *testing.T) {
	// Products escape literal workspace roots before embedding them in glob
	// permission rules. Shell compilation must decode those escapes back to the
	// operating-system path; otherwise Unix names containing backslashes or
	// metacharacters are denied at nonexistent doubled/escaped paths.
	r, skipped := deep.ShellRules([]deep.Permission{
		deep.Deny(deep.ReadWrite, `/tmp/repo\[x\]/secret`),
		deep.Deny(deep.ReadWrite, `/tmp/a\*b/secret`),
		deep.Deny(deep.ReadWrite, `/tmp/a\?b/secret`),
		deep.Deny(deep.ReadWrite, `/tmp/one\\two/secret`),
	})
	want := []string{`/tmp/repo[x]/secret`, `/tmp/a*b/secret`, `/tmp/a?b/secret`, `/tmp/one\two/secret`}
	if !slices.Equal(r.DenyRead, want) || !slices.Equal(r.DenyWrite, want) || len(skipped) != 0 {
		t.Fatalf("%+v skipped %v, want literal paths %q", r, skipped, want)
	}
}

// With a sandboxed shell, a denied directory is closed to execute too.
func TestPermissionsConfineTheShell(t *testing.T) {
	if !sandbox.Default().Available() {
		t.Skip("no OS sandbox")
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "secrets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secrets", "key.txt"), []byte("TOPSECRET"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("x", "execute", `{"command":"cat secrets/key.txt; echo done"}`),
		call("y", "execute", `{"command":"echo hi > secrets/new.txt && echo wrote"}`),
		text("done"),
	}})
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithBackend(deep.LocalShellBackend(root, sandbox.Spec{})),
		deep.WithPermissions(deep.Deny(deep.ReadWrite, "/secrets/**")))
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if out := toolText(res, "x"); strings.Contains(out, "TOPSECRET") || !strings.Contains(out, "done") {
		t.Fatalf("read through the shell: %q", out)
	}
	if out := toolText(res, "y"); strings.Contains(out, "wrote") {
		t.Fatalf("write through the shell: %q", out)
	}
	if _, err := os.Stat(filepath.Join(root, "secrets", "new.txt")); err == nil {
		t.Fatal("the denied directory was written")
	}
}

// With binary offload, media leave the message history for the backend
// and come back for each model call.
func TestBinaryOffload(t *testing.T) {
	root := t.TempDir()
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 4096)...)
	if err := os.WriteFile(filepath.Join(root, "pic.png"), png, 0o644); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true, Images: true},
		Steps: []fake.Step{call("r", "read_file", `{"file_path":"/pic.png"}`), text("a picture"), text("still")}})
	a, _ := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(root)), deep.WithBinaryOffload(""))
	userImg := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "see"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: png}}}
	if _, err := a.Invoke(ctx, "t", deep.UserMessages(userImg)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("again")); err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	var refs int
	var walk func([]schema.Block)
	walk = func(bs []schema.Block) {
		for _, b := range bs {
			walk(b.Content)
			if b.IsMedia() {
				if len(b.Data) > 0 {
					t.Fatalf("media still inline in the history: %s ref=%q", b.Type, b.Ref)
				}
				refs++
			}
		}
	}
	view, err := log.BuildView(entries)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range view.Messages {
		walk(msg.Content)
	}
	files, _ := os.ReadDir(filepath.Join(root, "blobs"))
	if refs != 2 || len(files) != 1 { // the same bytes: one blob
		t.Fatalf("refs %d blobs %d", refs, len(files))
	}
	var restored int
	last := m.Requests()[len(m.Requests())-1]
	for _, msg := range last.Messages {
		for _, b := range msg.Content {
			for _, sub := range append([]schema.Block{b}, b.Content...) {
				if sub.IsMedia() && len(sub.Data) == len(png) {
					restored++
				}
			}
		}
	}
	if restored != 2 {
		t.Fatalf("media restored in the request: %d", restored)
	}
}

// Bytes that are not UTF-8 survive the thread state's JSON checkpoints.
func TestStateBackendKeepsBinaryFiles(t *testing.T) {
	bin := []byte{0, 0xff, 0xfe, 'x', 0x80}
	sb := deep.StateBackend()
	put := tool.Func(tool.Spec{Name: "put", Version: "1", Effect: tool.EffectWorkspaceWrite, Description: "put"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), sb.Write(ctx, "/img.bin", bin)
		})
	get := tool.Func(tool.Spec{Name: "get", Version: "1", Effect: tool.EffectReadOnly, Description: "get"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			got, err := sb.Read(ctx, "/img.bin")
			return tool.TextResult(fmt.Sprintf("%x", got), false), err
		})
	m := fake.New(fake.Config{Steps: []fake.Step{call("p", "put", `{}`), call("g", "get", `{}`), text("done")}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithTools(put, get))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "g"); got != fmt.Sprintf("%x", bin) {
		t.Fatalf("read back %s, want %x", got, bin)
	}
	entries, err := a.Entries(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if f := deep.Files.Get(entries)["/img.bin"]; f == nil || string(f.Bytes()) != string(bin) {
		t.Fatalf("state file = %+v", f)
	}
}

func TestCodingPermissionChecksResolvedWorkdirPath(t *testing.T) {
	dir := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"path":"secret/x.txt","content":"x"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithFileToolDialect(deep.DialectCoding),
		deep.WithBackend(coding.Workspace()), deep.WithAgentOptions(func(c *agent.Config) { c.Workdir = dir }),
		deep.WithPermissions(deep.Deny(deep.Write, filepath.ToSlash(dir)+"/secret/**")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "w"), "permission denied") {
		t.Fatalf("resolved write was not denied: %q", toolText(res, "w"))
	}
	if _, err := os.Stat(filepath.Join(dir, "secret", "x.txt")); !os.IsNotExist(err) {
		t.Fatalf("denied file exists or stat failed: %v", err)
	}
}

func TestEditedFileApprovalIsRechecked(t *testing.T) {
	b := deep.FilesystemBackend(t.TempDir())
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/allowed/x.txt","content":"x"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(b),
		deep.WithInterruptOn("write_file"), deep.WithPermissions(deep.Deny(deep.Write, "/denied/**")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil || len(res.Pending) != 1 {
		t.Fatalf("expected approval pause: %v %+v", err, res)
	}
	res, err = a.Resume(ctx, "t", deep.Decide(res, func(deep.ApprovalRequest) deep.Decision {
		return deep.Decision{Type: deep.Edit, Args: json.RawMessage(`{"file_path":"/denied/x.txt","content":"x"}`)}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "w"), "permission denied") {
		t.Fatalf("edited write was not rechecked: %q", toolText(res, "w"))
	}
	if _, err := b.Read(ctx, "/denied/x.txt"); err == nil {
		t.Fatal("denied edited write reached the backend")
	}
}

func TestHumanInTheLoopEditRecordsEffectiveInput(t *testing.T) {
	b := deep.FilesystemBackend(t.TempDir())
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/original.txt","content":"model input"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(b), deep.WithInterruptOn("write_file"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil || len(res.Pending) != 1 {
		t.Fatalf("expected approval pause: %v %+v", err, res)
	}
	edited := `{"file_path":"/edited.txt","content":"operator replacement"}`
	res, err = a.Resume(ctx, "t", deep.Decide(res, func(deep.ApprovalRequest) deep.Decision {
		return deep.Decision{Type: deep.Edit, Args: json.RawMessage(edited)}
	}))
	if err != nil {
		t.Fatal(err)
	}
	file, err := b.Read(ctx, "/edited.txt")
	if err != nil || string(file) != "operator replacement" {
		t.Fatalf("edited write content %+v, %v", file, err)
	}
	var useInput, resultInput string
	for _, message := range res.Messages {
		for _, block := range message.Content {
			if block.ToolCallID != "w" {
				continue
			}
			switch block.Type {
			case schema.BlockToolUse:
				useInput = string(block.Input)
			case schema.BlockToolResult:
				resultInput = string(block.Input)
			}
		}
	}
	if useInput != `{"file_path":"/original.txt","content":"model input"}` || resultInput != edited {
		t.Fatalf("provenance inputs use=%q result=%q", useInput, resultInput)
	}
}

func TestHumanInTheLoopRespondMarksSyntheticResult(t *testing.T) {
	b := deep.FilesystemBackend(t.TempDir())
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/responded.txt","content":"must not be written"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(b), deep.WithMiddleware(deep.HumanInTheLoop(map[string]deep.InterruptConfig{
		"write_file": {Allowed: []deep.DecisionType{deep.Approve, deep.Edit, deep.Reject, deep.Respond}},
	})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil || len(res.Pending) != 1 {
		t.Fatalf("expected approval pause: %v %+v", err, res)
	}
	res, err = a.Resume(ctx, "t", deep.Decide(res, func(deep.ApprovalRequest) deep.Decision {
		return deep.Decision{Type: deep.Respond, Message: "operator completed it manually"}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Read(ctx, "/responded.txt"); err == nil {
		t.Fatal("respond unexpectedly executed write_file")
	}
	marked := false
	for _, message := range res.Messages {
		for _, block := range message.Content {
			marked = marked || block.Type == schema.BlockToolResult && block.ToolCallID == "w" && block.Source == deep.RespondResultSource
		}
	}
	if !marked {
		t.Fatalf("respond tool result is not marked as operator-supplied: %+v", res.Messages)
	}
}

func TestEmptyDefaultPathKeepsRootPermissions(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("d", "delete", `{"file_path":""}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)),
		deep.WithAgentOptions(func(c *agent.Config) { c.Workdir = dir }), deep.WithPermissions(deep.Deny(deep.Write, "/")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(toolText(res, "d"), "permission denied") {
		t.Fatalf("empty root delete was not denied: %q", toolText(res, "d"))
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Fatalf("root delete removed workspace content: %v", err)
	}
}
