package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// wdEnv is an engine whose WorkdirRoots is <tmp>/roots.
type wdEnv struct {
	e       *runtime.Engine
	engineW string // the engine workdir
	root    string // allowed root (resolved)
	outside string // a directory outside every root
	seen    *seenCalls
}

type seenCalls struct {
	mu        sync.Mutex
	workdirs  []string
	sandboxes []string
}

func (s *seenCalls) record(c tool.Call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workdirs = append(s.workdirs, c.Workdir)
	sb := ""
	if c.Sandbox != nil {
		sb = c.Sandbox.Workspace
	}
	s.sandboxes = append(s.sandboxes, sb)
}

func (s *seenCalls) last() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.workdirs) == 0 {
		return "", ""
	}
	return s.workdirs[len(s.workdirs)-1], s.sandboxes[len(s.sandboxes)-1]
}

func resolved(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func probeTool(seen *seenCalls) tool.Tool {
	return funcTool("probe", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		seen.record(c)
		return tool.TextResult("wd="+c.Workdir, false), nil
	})
}

func newWdEnv(t *testing.T, m model.Model, roots func(root string) []string, extra func(*runtime.Config), tools ...tool.Tool) *wdEnv {
	t.Helper()
	base := resolved(t, t.TempDir())
	root := filepath.Join(base, "roots")
	engineW := filepath.Join(base, "engine")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, engineW, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	seen := &seenCalls{}
	cfg := runtime.Config{Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": m},
		Tools: regWith(t, append([]tool.Tool{probeTool(seen)}, tools...)...), Workdir: engineW, Retry: fastRetry()}
	if roots != nil {
		cfg.WorkdirRoots = roots(root)
	}
	if extra != nil {
		extra(&cfg)
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return &wdEnv{e: e, engineW: engineW, root: root, outside: outside, seen: seen}
}

func rootsOf(root string) []string { return []string{root} }

func callProbe(id string) fake.Step {
	return fake.Step{Message: toolMsg(id, "probe", json.RawMessage(`{}`))}
}

func probeModel() model.Model {
	return fake.New(fake.Config{Steps: []fake.Step{callProbe("p1"), {Message: textMsg("done")}}})
}

func (w *wdEnv) submit(def agent.Definition) (runtime.RunRef, error) {
	return w.e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
}

func TestPerRunWorkdirReachesToolsAndSandbox(t *testing.T) {
	w := newWdEnv(t, probeModel(), rootsOf, nil)
	dir := filepath.Join(w.root, "wt1")
	os.MkdirAll(dir, 0o755)
	def := autoDef("probe")
	def.Workdir = dir
	def.Sandbox = sandbox.ModeWorkspaceWrite
	ref, err := w.submit(def)
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, w.e, ref.RunID, store.RunSucceeded)
	if wd, sb := w.seen.last(); wd != dir || sb != dir {
		t.Fatalf("tool workdir %q, sandbox workspace %q, want %q for both", wd, sb, dir)
	}
	// the stored definition keeps the Workdir
	v, _ := w.e.Get(context.Background(), ref.RunID)
	if v.Record.Definition.Workdir != dir {
		t.Fatalf("stored workdir %q", v.Record.Definition.Workdir)
	}
}

func TestEmptyWorkdirUsesTheEngineWorkdir(t *testing.T) {
	w := newWdEnv(t, probeModel(), nil, nil) // no roots configured at all
	def := autoDef("probe")
	def.Sandbox = sandbox.ModeWorkspaceWrite
	ref, err := w.submit(def)
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, w.e, ref.RunID, store.RunSucceeded)
	if wd, sb := w.seen.last(); wd != w.engineW || sb != w.engineW {
		t.Fatalf("workdir %q sandbox %q, want engine workdir %q", wd, sb, w.engineW)
	}
}

func TestWorkdirValidation(t *testing.T) {
	w := newWdEnv(t, probeModel(), rootsOf, nil)
	file := filepath.Join(w.root, "afile")
	os.WriteFile(file, []byte("x"), 0o644)
	good := filepath.Join(w.root, "good")
	os.MkdirAll(good, 0o755)
	nested := filepath.Join(good, "deeper", "still")
	os.MkdirAll(nested, 0o755)
	escape := filepath.Join(w.root, "escape")
	if err := os.Symlink(w.outside, escape); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(w.root, "inside-link")
	if err := os.Symlink(good, inside); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, dir string
		ok        bool
	}{
		{"inside root", good, true},
		{"nested inside root", nested, true},
		{"symlink to a dir inside the root", inside, true},
		{"equal to the root", w.root, false},
		{"equal to the root with a trailing slash", w.root + "/", false},
		{"root via dot segments", filepath.Join(w.root, "good", ".."), false},
		{"outside every root", w.outside, false},
		{"the engine workdir", w.engineW, false},
		{"parent of the root", filepath.Dir(w.root), false},
		{"symlink escaping the root", escape, false},
		{"path through an escaping symlink", filepath.Join(escape, "x"), false},
		{"dot-dot escape", filepath.Join(good, "..", "..", "outside"), false},
		{"relative path", "good", false},
		{"missing directory", filepath.Join(w.root, "missing"), false},
		{"a file", file, false},
		{"sibling sharing the root's prefix", w.root + "-evil", false},
	}
	os.MkdirAll(w.root+"-evil", 0o755)
	for _, c := range cases {
		def := autoDef("probe")
		def.Workdir = c.dir
		_, err := w.submit(def)
		if c.ok && err != nil {
			t.Errorf("%s: rejected: %v", c.name, err)
		}
		if !c.ok {
			if err == nil {
				t.Errorf("%s: accepted %q", c.name, c.dir)
			} else if schema.CodeOf(err) != schema.CodeInvalidInput || !strings.Contains(err.Error(), "workdir not allowed") {
				t.Errorf("%s: wrong error %v", c.name, err)
			}
		}
	}
}

func TestWorkdirRejectedWithoutRoots(t *testing.T) {
	w := newWdEnv(t, probeModel(), nil, nil)
	def := autoDef("probe")
	def.Workdir = w.outside
	if _, err := w.submit(def); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("no roots configured must reject every workdir: %v", err)
	}
	// a configured root that does not exist allows nothing either
	w2 := newWdEnv(t, probeModel(), func(root string) []string { return []string{filepath.Join(root, "nope")} }, nil)
	def.Workdir = w2.root
	if _, err := w2.submit(def); err == nil {
		t.Fatal("a non-existent root must not allow anything")
	}
}

func TestEnqueueDefinitionOverrideIsValidated(t *testing.T) {
	w := newWdEnv(t, fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("one")}, {Message: textMsg("two")}}}), rootsOf, nil)
	ref, err := w.submit(autoDef())
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, w.e, ref.RunID, store.RunSucceeded)
	bad := autoDef()
	bad.Workdir = w.outside
	_, err = w.e.Enqueue(context.Background(), runtime.EnqueueInput{TaskID: ref.TaskID, Definition: &bad, Content: runtime.TextInput("next")})
	if schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("enqueue with an outside workdir: %v", err)
	}
	dir := filepath.Join(w.root, "q")
	os.MkdirAll(dir, 0o755)
	okDef := autoDef()
	okDef.Workdir = dir
	if _, err := w.e.Enqueue(context.Background(), runtime.EnqueueInput{TaskID: ref.TaskID, Definition: &okDef, Content: runtime.TextInput("next")}); err != nil {
		t.Fatalf("enqueue with an allowed workdir: %v", err)
	}
}

func TestRemovedWorkdirFailsTheToolCallNotTheRun(t *testing.T) {
	var dir string
	rm := funcTool("rmdir", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("removed", false), os.RemoveAll(dir)
	})
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("r1", "rmdir", json.RawMessage(`{}`))},
		callProbe("p1"),
		{Message: textMsg("finished anyway")},
	}})
	w := newWdEnv(t, m, rootsOf, nil, rm)
	dir = filepath.Join(w.root, "gone")
	os.MkdirAll(dir, 0o755)
	def := autoDef("probe", "rmdir")
	def.Workdir = dir
	ref, err := w.submit(def)
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, w.e, ref.RunID, store.RunSucceeded)
	if rec.Result != "finished anyway" {
		t.Fatalf("the run must go on after the failed call: %+v", rec)
	}
	v, _ := w.e.Get(context.Background(), ref.RunID)
	var probe *store.CallRecord
	for i := range v.Calls {
		if v.Calls[i].Name == "probe" {
			probe = &v.Calls[i]
		}
	}
	if probe == nil || probe.Status != store.CallFailed || probe.Result == nil || !strings.Contains(probe.Result.Content[0].Text, "workdir unavailable") {
		t.Fatalf("probe call = %+v", probe)
	}
	if wd, _ := w.seen.last(); wd != "" {
		t.Fatalf("the tool must not have run (saw %q)", wd)
	}
}

func TestChildAgentInheritsTheParentsWorkdir(t *testing.T) {
	m := &routingModel{fn: func(req *model.Request) model.Stream {
		switch lastUserText(req) {
		case "root":
			return &oneShot{msg: toolMsg("tk1", "task", json.RawMessage(`{"description":"child work","subagent_type":"kid"}`))}
		case "child work":
			if hasToolResult(req) {
				return text("child done")
			}
			return &oneShot{msg: toolMsg("cp1", "probe", json.RawMessage(`{}`))}
		default:
			return text("parent done")
		}
	}}
	var elsewhere string
	w := newWdEnv(t, m, rootsOf, func(c *runtime.Config) {
		c.SubAgents = map[string]agent.Definition{
			// the named child tries to pick its own directory
			"kid": {Name: "kid", Instructions: "k", Tools: []string{"probe"}, Workdir: "/definitely/elsewhere"},
		}
	})
	elsewhere = w.outside
	_ = elsewhere
	dir := filepath.Join(w.root, "parent")
	os.MkdirAll(dir, 0o755)
	def := autoDef("task", "probe")
	def.Workdir = dir
	def.SubAgents = agent.NamedSubAgents("kid")
	ref, err := w.e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("root")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, w.e, ref.RunID, store.RunSucceeded)
	if wd, _ := w.seen.last(); wd != dir {
		t.Fatalf("the child's tool ran in %q, want the parent's %q", wd, dir)
	}
	// the child run record carries the parent's workdir
	runs, _ := w.e.ListRuns(context.Background(), 10)
	found := false
	for _, r := range runs {
		if r.ParentRunID == ref.RunID {
			found = true
			if r.Definition.Workdir != dir {
				t.Fatalf("child definition workdir %q", r.Definition.Workdir)
			}
		}
	}
	if !found {
		t.Fatal("no child run")
	}
}

func hasToolResult(req *model.Request) bool {
	for _, m := range req.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult {
				return true
			}
		}
	}
	return false
}

// workdirRecorder is a recoverable tool recording where Reconcile ran.
type workdirRecorder struct {
	inner   tool.Tool
	mu      sync.Mutex
	workdir []string
}

func (r *workdirRecorder) Spec() tool.Spec { return r.inner.Spec() }
func (r *workdirRecorder) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	return r.inner.Execute(ctx, c)
}
func (r *workdirRecorder) Reconcile(ctx context.Context, c tool.Call) (tool.Result, bool, error) {
	r.mu.Lock()
	r.workdir = append(r.workdir, c.Workdir)
	r.mu.Unlock()
	return tool.TextResult("applied", false), true, nil
}

func TestRecoveryReconcileGetsTheRunsWorkdir(t *testing.T) {
	started := make(chan struct{}, 1)
	rt := &workdirRecorder{inner: funcTool("wt", tool.EffectExternalWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		return tool.Result{}, ctx.Err()
	})}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("w1", "wt", json.RawMessage(`{}`))}, {Message: textMsg("final")}}})
	base := resolved(t, t.TempDir())
	root, engineW := filepath.Join(base, "roots"), filepath.Join(base, "engine")
	dir := filepath.Join(root, "wt")
	for _, d := range []string{dir, engineW} {
		os.MkdirAll(d, 0o755)
	}
	cfg := runtime.Config{Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t, rt), Workdir: engineW, WorkdirRoots: []string{root}, Retry: fastRetry()}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	def := autoDef("wt")
	def.Workdir = dir
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("wt never dispatched")
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.workdir) == 0 || rt.workdir[0] != dir {
		t.Fatalf("Reconcile workdirs = %v, want [%s]", rt.workdir, dir)
	}
}
