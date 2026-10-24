package graph

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func testRegistry() Registry {
	return Registry{
		Funcs:  map[string]Func{"norm": nil},
		Agents: map[string]bool{"researcher": true},
		Tools:  map[string]bool{"grep": true},
		Graphs: map[string]Graph{},
	}
}

func base() Graph {
	return New("g", "1").
		State("input", "").
		State("out", "").
		Compute("c", "norm", "out").
		StartFrom("c").OutputKey("out").Build()
}

func TestValidateOK(t *testing.T) {
	if err := Validate(base(), testRegistry()); err != nil {
		t.Fatal(err)
	}
}

func TestValidateUnknownEdgeTarget(t *testing.T) {
	g := base()
	n := g.Nodes["c"]
	n.Next = []Edge{{To: "missing"}}
	g.Nodes["c"] = n
	if err := Validate(g, testRegistry()); err == nil ||
		!strings.Contains(err.Error(), "unknown node") {
		t.Fatalf("want unknown node error, got %v", err)
	}
}

func TestValidateUnknownStart(t *testing.T) {
	g := base()
	g.Start = "missing"
	if err := Validate(g, testRegistry()); err == nil {
		t.Fatal("want start error")
	}
}

func TestValidateUndeclaredTemplateKey(t *testing.T) {
	g := base()
	g.Nodes["c"] = Node{Kind: KindAgent, Agent: "general",
		Prompt: "do {{undeclared}}", Out: "out"}
	if err := Validate(g, testRegistry()); err == nil ||
		!strings.Contains(err.Error(), "not declared") {
		t.Fatalf("want undeclared key error, got %v", err)
	}
	// Same for a tool input template.
	g = base()
	g.Nodes["c"] = Node{Kind: KindTool, Tool: "grep",
		Input: json.RawMessage(`{"q":"{{undeclared}}"}`), Out: "out"}
	if err := Validate(g, testRegistry()); err == nil {
		t.Fatal("want undeclared key error for tool input")
	}
}

func TestValidateUndeclaredOut(t *testing.T) {
	g := base()
	n := g.Nodes["c"]
	n.Out = "missing"
	g.Nodes["c"] = n
	if err := Validate(g, testRegistry()); err == nil {
		t.Fatal("want out error")
	}
}

func TestValidateUndeclaredCondKey(t *testing.T) {
	g := base()
	n := g.Nodes["c"]
	n.Next = []Edge{{To: END, When: &Cond{Key: "nope", Op: "exists"}}}
	g.Nodes["c"] = n
	if err := Validate(g, testRegistry()); err == nil {
		t.Fatal("want cond key error")
	}
}

func TestValidateUnboundedLoop(t *testing.T) {
	g := base()
	c := g.Nodes["c"]
	c.Next = []Edge{{To: "c"}}
	g.Nodes["c"] = c
	if err := Validate(g, testRegistry()); err == nil ||
		!strings.Contains(err.Error(), "max_visits") {
		t.Fatalf("want loop error, got %v", err)
	}
}

func TestValidateBoundedLoopOK(t *testing.T) {
	// a→b→a: bounding one node suffices.
	g := New("g", "1").State("input", "").State("o", "").
		Compute("a", "norm", "o").Compute("b", "norm", "o").
		StartFrom("a").OutputKey("o").Build()
	a := g.Nodes["a"]
	a.Next = []Edge{{To: "b"}}
	a.MaxVisits = 3
	g.Nodes["a"] = a
	b := g.Nodes["b"]
	b.Next = []Edge{{To: "a"}}
	g.Nodes["b"] = b
	if err := Validate(g, testRegistry()); err != nil {
		t.Fatalf("bounded loop rejected: %v", err)
	}
}

func TestValidateUnregistered(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Graph)
	}{
		{"func", func(g *Graph) {
			n := g.Nodes["c"]
			n.Func = "nope"
			g.Nodes["c"] = n
		}},
		{"tool", func(g *Graph) {
			g.Nodes["c"] = Node{Kind: KindTool, Tool: "nope",
				Input: json.RawMessage(`{}`), Out: "out"}
		}},
		{"agent", func(g *Graph) {
			g.Nodes["c"] = Node{Kind: KindAgent, Agent: "nope",
				Prompt: "hi", Out: "out"}
		}},
	}
	for _, tc := range cases {
		g := base()
		tc.mut(&g)
		if err := Validate(g, testRegistry()); err == nil {
			t.Fatalf("%s: want unregistered error", tc.name)
		}
	}
}

func TestValidateParallelConflict(t *testing.T) {
	b1 := New("b1", "1").State("input", "").State("findings", "").
		Compute("x", "norm", "findings").StartFrom("x").
		OutputKey("findings").Build()
	b2 := New("b2", "1").State("input", "").State("findings", "").
		Compute("x", "norm", "findings").StartFrom("x").
		OutputKey("findings").Build()
	reg := testRegistry()
	reg.Graphs = map[string]Graph{"b1": b1, "b2": b2}
	g := New("g", "1").State("input", "").
		State("findings", ReducerLast).
		Parallel("p", []string{"b1", "b2"}, "").
		StartFrom("p").OutputKey("findings").Build()
	if err := Validate(g, reg); err == nil ||
		!strings.Contains(err.Error(), "reducer") {
		t.Fatalf("want parallel conflict error, got %v", err)
	}
	// append reducer resolves it
	g.State["findings"] = Field{Reducer: ReducerAppend}
	if err := Validate(g, reg); err != nil {
		t.Fatalf("append reducer still rejected: %v", err)
	}
}

func TestValidateRecursiveSubgraph(t *testing.T) {
	reg := testRegistry()
	g1 := New("g1", "1").State("input", "").State("o", "").
		Subgraph("s", "g2", nil, nil, "").
		StartFrom("s").OutputKey("o").Build()
	g2 := New("g2", "1").State("input", "").State("o", "").
		Subgraph("s", "g1", nil, nil, "").
		StartFrom("s").OutputKey("o").Build()
	reg.Graphs = map[string]Graph{"g1": g1, "g2": g2}
	if err := Validate(g1, reg); err == nil ||
		!strings.Contains(err.Error(), "recursive") {
		t.Fatalf("want recursive error, got %v", err)
	}
}

func TestValidateInterruptUsesImplicitInput(t *testing.T) {
	g := New("g", "1").State("o", "").
		Agent("a", "general", "do {{input}}", "o").
		StartFrom("a").OutputKey("o").Build()
	if err := Validate(g, testRegistry()); err != nil {
		t.Fatalf("implicit input key rejected: %v", err)
	}
}

// --- reducers -----------------------------------------------------------------

func TestReducers(t *testing.T) {
	st := map[string]json.RawMessage{}
	if err := Apply(st, Field{Reducer: ReducerLast}, "k", json.RawMessage(`"a"`)); err != nil {
		t.Fatal(err)
	}
	if err := Apply(st, Field{Reducer: ReducerLast}, "k", json.RawMessage(`"b"`)); err != nil {
		t.Fatal(err)
	}
	if string(st["k"]) != `"b"` {
		t.Fatalf("last: %s", st["k"])
	}
	st = map[string]json.RawMessage{"k": json.RawMessage(`["a"]`)}
	if err := Apply(st, Field{Reducer: ReducerAppend}, "k", json.RawMessage(`"b"`)); err != nil {
		t.Fatal(err)
	}
	if string(st["k"]) != `["a","b"]` {
		t.Fatalf("append: %s", st["k"])
	}
	st = map[string]json.RawMessage{"k": json.RawMessage(`{"x":1}`)}
	if err := Apply(st, Field{Reducer: ReducerMerge}, "k", json.RawMessage(`{"y":2}`)); err != nil {
		t.Fatal(err)
	}
	if string(st["k"]) != `{"x":1,"y":2}` {
		t.Fatalf("merge: %s", st["k"])
	}
	st = map[string]json.RawMessage{"k": json.RawMessage(`1.5`)}
	if err := Apply(st, Field{Reducer: ReducerSum}, "k", json.RawMessage(`2.5`)); err != nil {
		t.Fatal(err)
	}
	if string(st["k"]) != `4` {
		t.Fatalf("sum: %s", st["k"])
	}
	// append to missing key creates the array
	st = map[string]json.RawMessage{}
	if err := Apply(st, Field{Reducer: ReducerAppend}, "k", json.RawMessage(`"z"`)); err != nil {
		t.Fatal(err)
	}
	if string(st["k"]) != `["z"]` {
		t.Fatalf("append-init: %s", st["k"])
	}
}

// --- template -----------------------------------------------------------------

func TestRenderString(t *testing.T) {
	st := map[string]json.RawMessage{
		"task":  json.RawMessage(`"fix bug"`),
		"count": json.RawMessage(`3`),
		"obj":   json.RawMessage(`{"a":{"b":"deep"}}`),
	}
	got, err := RenderString("do {{task}} now", st)
	if err != nil || got != "do fix bug now" {
		t.Fatalf("render: %q %v", got, err)
	}
	got, err = RenderString("{{obj.a.b}}", st)
	if err != nil || got != "deep" {
		t.Fatalf("dotted: %q %v", got, err)
	}
	got, err = RenderString("n={{count}}", st)
	if err != nil || got != "n=3" {
		t.Fatalf("inline num: %q %v", got, err)
	}
	if _, err := RenderString("{{missing}}", st); err == nil {
		t.Fatal("want missing-key error")
	}
}

func TestRenderJSON(t *testing.T) {
	st := map[string]json.RawMessage{
		"path":  json.RawMessage(`"src"`),
		"flags": json.RawMessage(`["-a","-b"]`),
	}
	out, err := RenderJSON(json.RawMessage(
		`{"dir":"{{path}}","args":"{{flags}}","x":"p{{path}}p"}`), st)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	if m["dir"] != "src" || m["x"] != "psrcp" {
		t.Fatalf("bad render: %s", out)
	}
	arr, ok := m["args"].([]any)
	if !ok || len(arr) != 2 || arr[0] != "-a" {
		t.Fatalf("whole-value placeholder should preserve type: %s", out)
	}
}

// --- conditions ---------------------------------------------------------------

func TestCondEval(t *testing.T) {
	st := map[string]json.RawMessage{
		"verdict": json.RawMessage(`{"pass":true}`),
		"n":       json.RawMessage(`2`),
	}
	cases := []struct {
		c    Cond
		want bool
	}{
		{Cond{Key: "verdict.pass", Op: "truthy"}, true},
		{Cond{Key: "verdict.pass", Op: "falsy"}, false},
		{Cond{Key: "verdict.miss", Op: "exists"}, false},
		{Cond{Key: "verdict.pass", Op: "exists"}, true},
		{Cond{Key: "n", Op: "eq", Value: json.RawMessage(`2`)}, true},
		{Cond{Key: "n", Op: "ne", Value: json.RawMessage(`3`)}, true},
		{Cond{Key: "n", Op: "eq", Value: json.RawMessage(`"2"`)}, false},
	}
	for i, tc := range cases {
		if got := tc.c.Eval(st); got != tc.want {
			t.Fatalf("case %d: want %v", i, tc.want)
		}
	}
}

func TestDigestStable(t *testing.T) {
	g1 := base()
	g2 := base()
	if g1.Digest() != g2.Digest() {
		t.Fatal("identical graphs must share a digest")
	}
	g2.Nodes["c"] = Node{Kind: KindCompute, Func: "other", Out: "out"}
	if g1.Digest() == g2.Digest() {
		t.Fatal("different graphs must differ in digest")
	}
}

func TestFuncSignature(t *testing.T) {
	// Compile-time check that Func has the documented shape.
	var f Func = func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return json.Marshal("ok")
	}
	out, err := f(context.Background(), nil)
	if err != nil || string(out) != `"ok"` {
		t.Fatalf("%s %v", out, err)
	}
}
