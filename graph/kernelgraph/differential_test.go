package kernelgraph_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
)

// The compiled kernel workflow and the engine's graph executor reach the
// same final state and result for the same graphs (compute, conditions,
// loops, reducers, parallel, subgraph, map, on_error).
func TestSameResultAsTheEngine(t *testing.T) {
	inc := func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) { return jraw(1), nil }
	upper := func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
		var s string
		json.Unmarshal(st["item"], &s)
		return jraw("<" + s + ">"), nil
	}
	boom := func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
		return nil, context.DeadlineExceeded
	}
	funcs := map[string]graph.Func{"inc": inc, "upper": upper, "boom": boom,
		"a": set("A"), "b": set(map[string]int{"k": 2}), "fin": set("done")}

	b1 := graph.New("b1", "1").State("input", "").State("notes", graph.ReducerAppend).Compute("n", "a", "notes").StartFrom("n").OutputKey("notes").Build()
	b2 := graph.New("b2", "1").State("input", "").State("notes", graph.ReducerAppend).Compute("n", "fin", "notes").StartFrom("n").OutputKey("notes").Build()
	sub := graph.New("sub", "1").State("x", "").State("obj", graph.ReducerMerge).Compute("m", "b", "obj").StartFrom("m").OutputKey("obj").Build()
	item := graph.New("item", "1").State("item", "").State("out", "").Compute("u", "upper", "out").StartFrom("u").OutputKey("out").Build()
	children := map[string]graph.Graph{"b1": b1, "b2": b2, "sub": sub, "item": item}

	cases := map[string]graph.Graph{
		"loop": graph.New("loop", "1").State("input", "").State("count", graph.ReducerSum).State("end", "").
			Compute("inc", "inc", "count",
				graph.Edge{To: "inc", When: &graph.Cond{Key: "count", Op: "lt", Value: jraw(4)}}, graph.Edge{To: "fin"}).
			Compute("fin", "fin", "end").MaxVisits("inc", 10).StartFrom("inc").OutputKey("end").Build(),
		"composite": graph.New("composite", "1").State("input", "").State("notes", graph.ReducerAppend).
			State("obj", graph.ReducerMerge).State("names", "").State("outs", "").
			Parallel("par", []string{"b1", "b2"}, "", graph.Edge{To: "sub"}).
			Subgraph("sub", "sub", map[string]string{"input": "x"}, map[string]string{"obj": "obj"}, "", graph.Edge{To: "map"}).
			Map("map", "names", "item", "item", "", 3, 0, "outs").
			InitStateValue("names", jraw([]string{"p", "q", "r", "s"})).
			StartFrom("par").OutputKey("outs").Build(),
		"onerror": func() graph.Graph {
			g := graph.New("onerror", "1").State("input", "").State("x", "").State("e", "").State("end", "").
				Compute("bad", "boom", "x").Compute("fin", "fin", "end").StartFrom("bad").OutputKey("end").Build()
			n := g.Nodes["bad"]
			n.OnError = &graph.ErrorRoute{To: "fin", Key: "e"}
			g.Nodes["bad"] = n
			return g
		}(),
	}
	all := map[string]graph.Graph{}
	for k, v := range children {
		all[k] = v
	}
	for k, v := range cases {
		all[k] = v
	}
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := runtime.New(ctx, runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Graphs: all, Funcs: funcs})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	for name, g := range cases {
		t.Run(name, func(t *testing.T) {
			ref, err := e.Submit(ctx, runtime.SubmitRequest{Input: runtime.TextInput("hello"), Definition: agent.Definition{
				Name: "g", Instructions: "x", Model: "fake", Graph: name, Policy: policy.Config{Mode: policy.ModeFullAuto}}})
			if err != nil {
				t.Fatal(err)
			}
			wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			v, err := e.WaitTerminal(wctx, ref.RunID)
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			keys := map[string]bool{}
			wf := compile(t, g, kernelgraph.Options{Funcs: funcs, Graphs: func(n string) (graph.Graph, bool) { g, ok := all[n]; return g, ok },
				Hooks: kernelgraph.Hooks{AfterNode: func(_ context.Context, s kernelgraph.StepInfo, _ graph.Node, _ json.RawMessage, _ map[string]json.RawMessage, _ error, _ string) error {
					mu.Lock()
					defer mu.Unlock()
					keys[s.Key] = true
					return nil
				}}})
			res, err := wf.Run(ctx, "t-"+name, "hello")
			if err != nil {
				t.Fatal(err)
			}
			if v.Record.Result != res.Text {
				t.Errorf("result: engine %q, kernel %q", v.Record.Result, res.Text)
			}
			for k, ev := range v.Graph.State {
				if k == "e" { // the error message wording differs; compare the route only
					continue
				}
				if !jsonEqual(ev, res.State[k]) {
					t.Errorf("state %s: engine %s, kernel %s", k, ev, res.State[k])
				}
			}
			// the hooks see exactly the engine's step log keys
			for _, st := range v.Graph.Steps {
				if !keys[st.StepKey] {
					t.Errorf("engine step %s not seen by the hooks (hooks saw %v)", st.StepKey, keys)
				}
			}
			if len(keys) != len(v.Graph.Steps) {
				t.Errorf("hooks saw %d steps, engine logged %d", len(keys), len(v.Graph.Steps))
			}
			if _, ok := v.Graph.State["e"]; ok != (res.State["e"] != nil) {
				t.Errorf("on_error key: engine %v, kernel %v", ok, res.State["e"] != nil)
			}
		})
	}
}

func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return string(a) == string(b)
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return string(xa) == string(ya)
}
