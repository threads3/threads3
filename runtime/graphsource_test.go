package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

func helperAgent() agent.Definition {
	return agent.Definition{Name: "helper", Instructions: "你是助理", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
}

func sourceOf(graphs ...graph.Graph) func(string) (graph.Graph, bool) {
	m := map[string]graph.Graph{}
	for _, g := range graphs {
		m[g.Name] = g
	}
	return func(name string) (graph.Graph, bool) { g, ok := m[name]; return g, ok }
}

func srcConfig(t *testing.T, st store.Store, m model.Model, src func(string) (graph.Graph, bool)) runtime.Config {
	t.Helper()
	return runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		GraphSource: src,
		SubAgentSource: func(scope, name string) (agent.Definition, bool) {
			if name == "helper" {
				return helperAgent(), true
			}
			return agent.Definition{}, false
		},
	}
}

// A graph that only the GraphSource knows runs; its agent node resolves the
// agent through the SubAgentSource allowlist path.
func TestGraphSourceRunsAndAllowlistedAgentNode(t *testing.T) {
	g := graph.New("wf:a:111111111111", "1").State("input", "").State("r", "").
		Agent("ask", "helper", "请汇报：{{input}}", "r").StartFrom("ask").OutputKey("r").Build()
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("helper says ok")}}})
	e, err := runtime.New(context.Background(), srcConfig(t, testStore(t), fm, sourceOf(g)))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if !e.HasGraph(g.Name) || e.HasGraph("wf:a:other") {
		t.Fatal("HasGraph must consult the source")
	}
	def := graphDef(g.Name)
	def.SubAgents = agent.NamedSubAgents("helper")
	ref := submitGraph(t, e, def, "进度")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "helper says ok" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	if len(v.Children) != 1 || v.Children[0].AgentName != "helper" {
		t.Fatalf("children = %+v", v.Children)
	}
	cv, _ := e.Get(context.Background(), v.Children[0].RunID)
	if cv.Record.Definition.Instructions != "你是助理" || cv.Record.Definition.Graph != "" {
		t.Fatalf("child definition = %+v", cv.Record.Definition)
	}
}

// Without the agent on the run definition's allowlist the node must fail:
// graph agent nodes never reach agents the owner did not list.
func TestGraphSourceAgentNodeRespectsAllowlist(t *testing.T) {
	g := graph.New("wf:b:222222222222", "1").State("input", "").State("r", "").
		Agent("ask", "helper", "go", "r").StartFrom("ask").OutputKey("r").Build()
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("never")}}})
	e, err := runtime.New(context.Background(), srcConfig(t, testStore(t), fm, sourceOf(g)))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	def := graphDef(g.Name)
	def.SubAgents = agent.NamedSubAgents("someone-else")
	ref := submitGraph(t, e, def, "x")
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || !strings.Contains(rec.Error.Message, "not allowed") {
		t.Fatalf("error = %+v", rec.Error)
	}
}

// Crash mid-run, reopen with a source that now also holds a newer graph:
// the run resumes the exact graph it started (resolved by name), and the
// agent node re-attaches to its single child.
func TestGraphSourceCrashRecoveryResumesSameGraph(t *testing.T) {
	v1 := graph.New("wf:a:aaaaaaaaaaaa", "1").State("input", "").State("r", "").
		Agent("ask", "helper", "go", "r").StartFrom("ask").OutputKey("r").Build()
	v2 := graph.New("wf:a:bbbbbbbbbbbb", "1").State("input", "").State("r", "").
		Compute("other", "x", "r").StartFrom("other").OutputKey("r").Build() // would fail: no such func
	st := testStore(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("kid done")}, {Message: textMsg("kid done")}}})
	cfg := srcConfig(t, st, fm, sourceOf(v1))
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	def := graphDef(v1.Name)
	def.SubAgents = agent.NamedSubAgents("helper")
	ref := submitGraph(t, e1, def, "hi")
	var childID string
	for i := 0; i < 300 && childID == ""; i++ {
		v, _ := e1.Get(context.Background(), ref.RunID)
		if v.Graph != nil {
			for _, s := range v.Graph.Steps {
				if s.ChildRunID != "" {
					childID = s.ChildRunID
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if childID == "" {
		t.Fatal("child never recorded")
	}
	e1.Close()

	cfg2 := srcConfig(t, st, fm, sourceOf(v1, v2)) // a "newer" graph exists now; the run keeps its own
	e2, err := runtime.New(context.Background(), cfg2)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ := e2.Get(context.Background(), ref.RunID)
	if len(v.Children) != 1 || v.Children[0].RunID != childID || v.Record.Result != "kid done" {
		t.Fatalf("children=%+v result=%q", v.Children, v.Record.Result)
	}
	if v.Record.Definition.Graph != v1.Name {
		t.Fatalf("definition graph = %q", v.Record.Definition.Graph)
	}
}

func TestValidateGraphSet(t *testing.T) {
	e, err := runtime.New(context.Background(), srcConfig(t, testStore(t), fake.New(fake.Config{}), nil))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ok := graph.New("wf:v", "1").State("input", "").State("r", "").
		Agent("ask", "writer", "x {{input}}", "r").StartFrom("ask").OutputKey("r").Build()
	if err := e.ValidateGraph(ok, []string{"writer"}); err != nil {
		t.Fatalf("valid graph rejected: %v", err)
	}
	if err := e.ValidateGraph(ok, nil); err == nil || !strings.Contains(err.Error(), `unknown agent "writer"`) {
		t.Fatalf("unknown agent accepted: %v", err)
	}
	bad := graph.New("wf:bad", "1").State("input", "").State("r", "").
		Tool("t", "no_such_tool", json.RawMessage(`{}`), "r").StartFrom("t").OutputKey("r").Build()
	if err := e.ValidateGraph(bad, nil); err == nil || !strings.Contains(err.Error(), "unknown tool") {
		t.Fatalf("unknown tool accepted: %v", err)
	}
	// parallel branches come from the sibling set
	branch := graph.New("wf:p/b1", "1").State("input", "").State("out1", "").
		Agent("w", "writer", "go", "out1").StartFrom("w").OutputKey("out1").Build()
	par := graph.New("wf:p", "1").State("input", "").State("out1", "").
		Parallel("fan", []string{"wf:p/b1"}, "").StartFrom("fan").OutputKey("out1").Build()
	if err := e.ValidateGraph(par, []string{"writer"}); err == nil || !strings.Contains(err.Error(), "unknown branch graph") {
		t.Fatalf("missing sibling accepted: %v", err)
	}
	if err := e.ValidateGraphSet(par, map[string]graph.Graph{"wf:p/b1": branch}, []string{"writer"}); err != nil {
		t.Fatalf("siblings rejected: %v", err)
	}
	// loops must be bounded
	loop := graph.New("wf:l", "1").State("input", "").State("r", "").
		Agent("a", "writer", "x", "r", graph.Edge{To: "a"}).StartFrom("a").OutputKey("r").Build()
	if err := e.ValidateGraph(loop, []string{"writer"}); err == nil || !strings.Contains(err.Error(), "max_visits") {
		t.Fatalf("unbounded loop accepted: %v", err)
	}
}
