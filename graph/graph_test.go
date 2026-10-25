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

func TestDigestOfExistingGraphIsUnchanged(t *testing.T) {
	g := New("wf", "1").State("input", ReducerLast).State("plan", ReducerLast).State("log", ReducerAppend).
		Model("plan", "Plan {{input}}", "plan", json.RawMessage(`{"type":"object"}`), Edge{To: "act", When: &Cond{Key: "plan.ok", Op: "truthy"}}, Edge{To: END}).
		Tool("act", "echo", json.RawMessage(`{"text":"{{plan}}"}`), "log").
		Agent("ask", "general", "do {{plan}}", "log").MaxVisits("ask", 3).
		StartFrom("plan").OutputKey("log").Build()
	// computed on the code before Node.Model and the extra Cond ops existed
	if got := g.Digest(); got != "4ed8fc6aaa3402c9c3c99d01e9e0a17fe6d4e3c08eedf7739a6d6bfc34e75b96" {
		t.Fatalf("digest of an existing graph changed: %s", got)
	}
	n := g.Nodes["plan"]
	n.Model = "m"
	g.Nodes["plan"] = n
	if g.Digest() == "4ed8fc6aaa3402c9c3c99d01e9e0a17fe6d4e3c08eedf7739a6d6bfc34e75b96" {
		t.Fatal("a node model must change the digest")
	}
}

func TestNodeModelValidation(t *testing.T) {
	base := func() Graph {
		return New("v", "1").State("input", "").State("o", "").Model("m", "x {{input}}", "o", nil).StartFrom("m").OutputKey("o").Build()
	}
	set := func(g Graph, node, model string) Graph {
		n := g.Nodes[node]
		n.Model = model
		g.Nodes[node] = n
		return g
	}
	reg := Registry{Models: map[string]bool{"second": true}, Tools: map[string]bool{"t": true}}
	if err := Validate(set(base(), "m", "second"), reg); err != nil {
		t.Fatal(err)
	}
	if err := Validate(set(base(), "m", "ghost"), reg); err == nil || !strings.Contains(err.Error(), "unknown model") {
		t.Fatalf("unregistered model: %v", err)
	}
	if err := Validate(set(base(), "m", "ghost"), Registry{}); err != nil {
		t.Fatalf("a nil Models set skips the check: %v", err)
	}
	tool := New("v", "1").State("input", "").State("o", "").Tool("t", "t", json.RawMessage(`{"a":"{{input}}"}`), "o").StartFrom("t").OutputKey("o").Build()
	if err := Validate(set(tool, "t", "second"), reg); err == nil || !strings.Contains(err.Error(), "model only applies to model nodes") {
		t.Fatalf("model on a tool node: %v", err)
	}
}

func TestNewCondOps(t *testing.T) {
	st := map[string]json.RawMessage{
		"s": json.RawMessage(`"Hello, World"`), "n": json.RawMessage(`7`), "q": json.RawMessage(`" 3.5 "`), "bad": json.RawMessage(`"abc"`),
		"arr": json.RawMessage(`["a",2,{"k":1}]`), "obj": json.RawMessage(`{"deep":{"v":"xyz","n":"12"}}`),
		"es": json.RawMessage(`""`), "ea": json.RawMessage(`[]`), "eo": json.RawMessage(`{}`), "nul": json.RawMessage(`null`),
		"zero": json.RawMessage(`0`), "f": json.RawMessage(`false`), "t": json.RawMessage(`true`),
	}
	c := func(key, op, val string) *Cond {
		cd := &Cond{Key: key, Op: op}
		if val != "" {
			cd.Value = json.RawMessage(val)
		}
		return cd
	}
	tests := []struct {
		name string
		cond *Cond
		want bool
	}{
		{"contains substring", c("s", "contains", `"World"`), true},
		{"contains case sensitive", c("s", "contains", `"world"`), false},
		{"contains non-string operand", c("s", "contains", `1`), false},
		{"contains in array: string", c("arr", "contains", `"a"`), true},
		{"contains in array: number", c("arr", "contains", `2`), true},
		{"contains in array: object", c("arr", "contains", `{"k":1}`), true},
		{"contains in array: absent", c("arr", "contains", `"zz"`), false},
		{"contains on a number", c("n", "contains", `7`), false},
		{"contains missing", c("missing", "contains", `"x"`), false},
		{"contains dotted", c("obj.deep.v", "contains", `"y"`), true},
		{"not_contains present", c("s", "not_contains", `"World"`), false},
		{"not_contains absent", c("s", "not_contains", `"zzz"`), true},
		{"not_contains missing key", c("missing", "not_contains", `"x"`), true},
		{"not_contains on a number", c("n", "not_contains", `7`), true},
		{"starts_with", c("s", "starts_with", `"Hello"`), true},
		{"starts_with no", c("s", "starts_with", `"World"`), false},
		{"starts_with non-string value", c("n", "starts_with", `"7"`), false},
		{"starts_with missing", c("missing", "starts_with", `"x"`), false},
		{"ends_with", c("s", "ends_with", `"World"`), true},
		{"ends_with no", c("s", "ends_with", `"Hello"`), false},
		{"ends_with dotted", c("obj.deep.v", "ends_with", `"z"`), true},
		{"gt number", c("n", "gt", `6`), true},
		{"gt equal", c("n", "gt", `7`), false},
		{"gte equal", c("n", "gte", `7`), true},
		{"lt", c("n", "lt", `8`), true},
		{"lt equal", c("n", "lt", `7`), false},
		{"lte equal", c("n", "lte", `7`), true},
		{"numeric string, trimmed", c("q", "gt", `3`), true},
		{"numeric string lt", c("q", "lt", `3.5`), false},
		{"numeric string lte", c("q", "lte", `3.5`), true},
		{"dotted numeric string", c("obj.deep.n", "gte", `12`), true},
		{"non numeric string", c("bad", "gt", `0`), false},
		{"non numeric string lt", c("bad", "lt", `100`), false},
		{"array is not a number", c("arr", "gt", `0`), false},
		{"bool is not a number", c("t", "gt", `0`), false},
		{"missing number", c("missing", "lt", `5`), false},
		{"empty: missing", c("missing", "empty", ``), true},
		{"empty: null", c("nul", "empty", ``), true},
		{"empty: empty string", c("es", "empty", ``), true},
		{"empty: empty array", c("ea", "empty", ``), true},
		{"empty: empty object", c("eo", "empty", ``), true},
		{"empty: zero is not empty", c("zero", "empty", ``), false},
		{"empty: false is not empty", c("f", "empty", ``), false},
		{"empty: text", c("s", "empty", ``), false},
		{"empty: array with items", c("arr", "empty", ``), false},
		{"not_empty: text", c("s", "not_empty", ``), true},
		{"not_empty: missing", c("missing", "not_empty", ``), false},
		{"not_empty: empty string", c("es", "not_empty", ``), false},
		{"not_empty: zero", c("zero", "not_empty", ``), true},
		{"not_empty: object", c("obj", "not_empty", ``), true},
		{"existing ops unchanged: eq", c("s", "eq", `"Hello, World"`), true},
		{"existing ops unchanged: truthy on empty string", c("es", "truthy", ``), false},
		{"unknown op", c("s", "matches", `"x"`), false},
	}
	for _, tc := range tests {
		if got := tc.cond.Eval(st); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestNewCondOpsValidation(t *testing.T) {
	mk := func(op, val string) Graph {
		g := New("v", "1").State("input", "").State("o", "").Compute("a", "f", "o").Compute("b", "f", "o").StartFrom("a").OutputKey("o").Build()
		n := g.Nodes["a"]
		w := &Cond{Key: "input", Op: op}
		if val != "" {
			w.Value = json.RawMessage(val)
		}
		n.Next = []Edge{{To: "b", When: w}}
		g.Nodes["a"] = n
		return g
	}
	reg := Registry{Funcs: map[string]Func{"f": nil}}
	ok := []struct{ op, val string }{
		{"contains", `"x"`}, {"contains", `1`}, {"not_contains", `"x"`}, {"starts_with", `"x"`}, {"ends_with", `"x"`},
		{"gt", `1`}, {"gte", `1.5`}, {"lt", `-2`}, {"lte", `0`}, {"empty", ``}, {"not_empty", ``}, {"eq", `1`}, {"ne", `"a"`},
	}
	for _, c := range ok {
		if err := Validate(mk(c.op, c.val), reg); err != nil {
			t.Errorf("%s %s rejected: %v", c.op, c.val, err)
		}
	}
	bad := []struct{ op, val, want string }{
		{"contains", ``, "requires value"}, {"not_contains", ``, "requires value"}, {"starts_with", ``, "requires value"}, {"gt", ``, "requires value"},
		{"starts_with", `1`, "needs a string"}, {"ends_with", `true`, "needs a string"},
		{"gt", `"3"`, "needs a number"}, {"gte", `null`, "needs a number"}, {"lt", `[1]`, "needs a number"}, {"lte", `"x"`, "needs a number"},
		{"matches", `"x"`, "unknown op"}, {"contains", `{bad`, "not valid JSON"},
	}
	for _, c := range bad {
		err := Validate(mk(c.op, c.val), reg)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s %q: err = %v, want %q", c.op, c.val, err, c.want)
		}
	}
}

func TestMapNodeValidation(t *testing.T) {
	child := New("child", "1").State("input", "").State("item", "").State("idx", "").State("r", "").
		Compute("c", "f", "r").StartFrom("c").OutputKey("r").Build()
	reg := Registry{Graphs: map[string]Graph{"child": child}, Funcs: map[string]Func{"f": nil}}
	mk := func(items, graphName, itemKey, indexKey string, conc, max int, out string) Graph {
		return New("outer", "1").State("input", "").State("list", "").State("res", "").
			Compute("mk", "f", "list").Map("m", items, graphName, itemKey, indexKey, conc, max, out).Edge("mk", "m", nil).
			StartFrom("mk").OutputKey("res").Build()
	}
	if err := Validate(mk("list", "child", "item", "idx", 2, 10, "res"), reg); err != nil {
		t.Fatalf("valid map rejected: %v", err)
	}
	if err := Validate(mk("list", "child", "", "", 0, 0, "res"), reg); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	for name, c := range map[string]struct {
		g    Graph
		want string
	}{
		"items undeclared":    {mk("nope", "child", "item", "", 1, 1, "res"), "items key"},
		"unknown graph":       {mk("list", "ghost", "item", "", 1, 1, "res"), "unknown map graph"},
		"concurrency too big": {mk("list", "child", "item", "", 5, 1, "res"), "concurrency"},
		"negative max":        {mk("list", "child", "item", "", 1, -1, "res"), "max_items"},
		"max too big":         {mk("list", "child", "item", "", 1, 201, "res"), "max_items"},
		"item key undeclared": {mk("list", "child", "zzz", "", 1, 1, "res"), "item key"},
		"index undeclared":    {mk("list", "child", "item", "zzz", 1, 1, "res"), "index key"},
		"out missing":         {mk("list", "child", "item", "", 1, 1, ""), "out required"},
		"out undeclared":      {mk("list", "child", "item", "", 1, 1, "zzz"), "out key"},
	} {
		if err := Validate(c.g, reg); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v (want %q)", name, err, c.want)
		}
	}
	// a map over its own graph is recursive
	self := New("loop", "1").State("input", "").State("list", "").State("item", "").State("res", "").
		Map("m", "list", "loop", "item", "", 1, 1, "res").StartFrom("m").OutputKey("res").Build()
	if err := Validate(self, Registry{Graphs: map[string]Graph{"loop": self}}); err == nil || !strings.Contains(err.Error(), "recursive") {
		t.Errorf("recursive map: %v", err)
	}
}

func TestInitStateKeysMustBeDeclaredAndDoNotChangeOldDigests(t *testing.T) {
	g := New("g", "1").State("input", "").State("name", "").State("r", "").Compute("c", "f", "r").StartFrom("c").OutputKey("r").Build()
	reg := Registry{Funcs: map[string]Func{"f": nil}}
	base := g.Digest()
	g2 := New("g", "1").State("input", "").State("name", "").State("r", "").Compute("c", "f", "r").InitStateValue("name", json.RawMessage(`"x"`)).StartFrom("c").OutputKey("r").Build()
	if err := Validate(g2, reg); err != nil {
		t.Fatal(err)
	}
	if g2.Digest() == base {
		t.Fatal("init_state must be part of the digest")
	}
	g3 := New("g", "1").State("input", "").State("r", "").Compute("c", "f", "r").InitStateValue("ghost", json.RawMessage(`1`)).StartFrom("c").OutputKey("r").Build()
	if err := Validate(g3, reg); err == nil || !strings.Contains(err.Error(), "init_state") {
		t.Fatalf("undeclared init_state key: %v", err)
	}
	// graphs without the new fields encode exactly as before (no new keys appear)
	b, _ := json.Marshal(g)
	for _, k := range []string{"init_state", "items", "item_key", "index_key", "concurrency", "max_items"} {
		if strings.Contains(string(b), k) {
			t.Fatalf("new field %q leaked into an old graph's encoding: %s", k, b)
		}
	}
}
