package kernelgraph_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
)

var ctx = context.Background()

func jraw(v any) json.RawMessage { b, _ := json.Marshal(v); return b }

func set(v any) graph.Func {
	return func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) { return jraw(v), nil }
}

func compile(t *testing.T, g graph.Graph, opt kernelgraph.Options) *kernelgraph.Workflow {
	t.Helper()
	wf, err := kernelgraph.Compile(g, opt)
	if err != nil {
		t.Fatal(err)
	}
	return wf
}

func TestSequentialConditionalAndLoop(t *testing.T) {
	var n atomic.Int32
	inc := func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
		n.Add(1)
		return jraw(1), nil
	}
	g := graph.New("loop", "1").State("input", "").State("count", graph.ReducerSum).State("done", "").
		Compute("inc", "inc", "count",
			graph.Edge{To: "inc", When: &graph.Cond{Key: "count", Op: "lt", Value: jraw(3)}},
			graph.Edge{To: "fin"}).
		Compute("fin", "fin", "done").
		MaxVisits("inc", 5).
		StartFrom("inc").OutputKey("done").Build()
	wf := compile(t, g, kernelgraph.Options{Funcs: map[string]graph.Func{"inc": inc, "fin": set("finished")}})
	res, err := wf.Run(ctx, "t", "hi")
	if err != nil || res.Text != "finished" || string(res.State["count"]) != "3" || n.Load() != 3 {
		t.Fatalf("%+v %v n=%d", res, err, n.Load())
	}
	if string(res.State["input"]) != `"hi"` {
		t.Fatalf("input = %s", res.State["input"])
	}

	// MaxVisits bounds a loop
	tight := g
	tight.Nodes = map[string]graph.Node{}
	for k, v := range g.Nodes {
		tight.Nodes[k] = v
	}
	in := tight.Nodes["inc"]
	in.MaxVisits = 2
	tight.Nodes["inc"] = in
	var ne *kernelgraph.NodeError
	if _, err := compile(t, tight, kernelgraph.Options{Funcs: map[string]graph.Func{"inc": inc, "fin": set("x")}}).Run(ctx, "u", ""); !errors.As(err, &ne) || ne.Code != "budget_exhausted" {
		t.Fatalf("max visits: %v", err)
	}
}

func TestParallelSubgraphAndMap(t *testing.T) {
	b1 := graph.New("b1", "1").State("input", "").State("findings", graph.ReducerAppend).
		Compute("f", "f1", "findings").StartFrom("f").OutputKey("findings").Build()
	b2 := graph.New("b2", "1").State("input", "").State("findings", graph.ReducerAppend).
		Compute("f", "f2", "findings").StartFrom("f").OutputKey("findings").Build()
	sub := graph.New("sub", "1").State("x", "").State("y", "").
		Compute("double", "double", "y").StartFrom("double").OutputKey("y").Build()
	item := graph.New("item", "1").State("item", "").State("idx", "").State("label", "").
		Compute("label", "label", "label").StartFrom("label").OutputKey("label").Build()
	graphs := map[string]graph.Graph{"b1": b1, "b2": b2, "sub": sub, "item": item}

	root := graph.New("root", "1").State("input", "").State("findings", graph.ReducerAppend).
		State("doubled", "").State("names", "").State("labels", "").
		Parallel("par", []string{"b1", "b2"}, "", graph.Edge{To: "sub"}).
		Subgraph("sub", "sub", map[string]string{"input": "x"}, map[string]string{"y": "doubled"}, "", graph.Edge{To: "map"}).
		Map("map", "names", "item", "item", "idx", 2, 0, "labels").
		InitStateValue("names", jraw([]string{"ann", "bob", "cy"})).
		StartFrom("par").OutputKey("labels").Build()
	funcs := map[string]graph.Func{
		"f1": set("from b1"), "f2": set("from b2"),
		"double": func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
			var s string
			json.Unmarshal(st["x"], &s)
			return jraw(s + s), nil
		},
		"label": func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
			var name string
			var i int
			json.Unmarshal(st["item"], &name)
			json.Unmarshal(st["idx"], &i)
			return jraw(strings.ToUpper(name) + string(rune('0'+i))), nil
		},
	}
	wf := compile(t, root, kernelgraph.Options{Funcs: funcs, Graphs: func(n string) (graph.Graph, bool) { g, ok := graphs[n]; return g, ok },
		Validate: &graph.Registry{Graphs: graphs}})
	res, err := wf.Run(ctx, "t", "ab")
	if err != nil {
		t.Fatal(err)
	}
	// each branch appends to findings; parallel folds branch outputs in order
	if got := string(res.State["findings"]); got != `[["from b1"],["from b2"]]` {
		t.Fatalf("findings = %s", got)
	}
	if string(res.State["doubled"]) != `"abab"` || string(res.Output) != `["ANN0","BOB1","CY2"]` {
		t.Fatalf("doubled=%s labels=%s", res.State["doubled"], res.Output)
	}
}

func TestInterruptsIncludingNestedOnes(t *testing.T) {
	ask := graph.New("ask", "1").State("item", "").State("ok", "").
		Interrupt("confirm", "ok").StartFrom("confirm").OutputKey("ok").Build()
	nodes := ask.Nodes["confirm"]
	nodes.Prompt = "confirm {{item}}?"
	ask.Nodes["confirm"] = nodes
	root := graph.New("root", "1").State("input", "").State("items", "").State("oks", "").State("final", "").
		Map("each", "items", "ask", "item", "", 2, 0, "oks", graph.Edge{To: "sign"}).
		Interrupt("sign", "final").
		InitStateValue("items", jraw([]string{"a", "b"})).
		StartFrom("each").OutputKey("final").Build()
	graphs := map[string]graph.Graph{"ask": ask}
	wf := compile(t, root, kernelgraph.Options{Graphs: func(n string) (graph.Graph, bool) { g, ok := graphs[n]; return g, ok }})

	res, err := wf.Run(ctx, "t", "")
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	var p kernelgraph.Pause
	json.Unmarshal(res.Interrupts[0].Value, &p)
	if p.Graph != "ask" || len(p.Nested) != 1 || !strings.Contains(string(firstValue(p.Nested)), "confirm a?") {
		t.Fatalf("pause = %+v", p)
	}
	// answer item a, then item b, then the parent's own interrupt
	for _, want := range []string{"confirm b?", "sign"} {
		res, err = wf.Resume(ctx, "t", kernelgraph.Answer(res, jraw(true)))
		if err != nil || !res.Interrupted() || !strings.Contains(string(res.Interrupts[0].Value), want) {
			t.Fatalf("want %q: %+v %v", want, res, err)
		}
	}
	res, err = wf.Resume(ctx, "t", kernelgraph.Answer(res, jraw("signed")))
	if err != nil || res.Interrupted() || res.Text != "signed" || string(res.State["oks"]) != "[true,true]" {
		t.Fatalf("%+v %v", res, err)
	}
}

func firstValue(m map[string]json.RawMessage) json.RawMessage {
	for _, v := range m {
		return v
	}
	return nil
}

func TestRetryTimeoutOnErrorAndDefaults(t *testing.T) {
	var tries atomic.Int32
	flaky := func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
		if tries.Add(1) < 3 {
			return nil, errors.New("transient")
		}
		return jraw("ok"), nil
	}
	slow := func(ctx context.Context, _ map[string]json.RawMessage) (json.RawMessage, error) {
		time.Sleep(2 * time.Second) // ignores ctx: the timeout still yields
		return jraw("late"), nil
	}
	g := graph.New("ft", "1").State("input", "").State("a", "").State("b", "").State("err", "").State("rescued", "").
		Compute("flaky", "flaky", "a", graph.Edge{To: "slow"}).
		Compute("slow", "slow", "b").
		Compute("rescue", "rescue", "rescued").
		StartFrom("flaky").OutputKey("rescued").Build()
	// retries on flaky; a timeout on slow routed by the graph default
	f := g.Nodes["flaky"]
	f.Retry = &graph.RetryPolicy{MaxAttempts: 3, BackoffMS: 1}
	g.Nodes["flaky"] = f
	s := g.Nodes["slow"]
	s.Timeout = "50ms"
	g.Nodes["slow"] = s
	g.Defaults = &graph.NodeDefaults{OnError: &graph.ErrorRoute{To: "rescue", Key: "err"}}
	wf := compile(t, g, kernelgraph.Options{Funcs: map[string]graph.Func{"flaky": flaky, "slow": slow, "rescue": set("rescued")}})
	start := time.Now()
	res, err := wf.Run(ctx, "t", "")
	if err != nil || res.Text != "rescued" || tries.Load() != 3 || time.Since(start) > time.Second {
		t.Fatalf("%+v %v tries=%d took=%v", res, err, tries.Load(), time.Since(start))
	}
	if !strings.Contains(string(res.State["err"]), `"code":"timeout"`) || !strings.Contains(string(res.State["err"]), `"node":"slow"`) {
		t.Fatalf("err = %s", res.State["err"])
	}
	if string(res.State["a"]) != `"ok"` {
		t.Fatalf("a = %s", res.State["a"])
	}
}

func TestCrashRecoveryResumesMapItems(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wf.db")
	var runs atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	work := func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
		var i int
		json.Unmarshal(st["idx"], &i)
		if i == 2 && fail.Load() {
			return nil, errors.New("crash on item 2")
		}
		runs.Add(1)
		return jraw(i * 10), nil
	}
	item := graph.New("item", "1").State("item", "").State("idx", "").State("v", "").
		Compute("w", "work", "v").StartFrom("w").OutputKey("v").Build()
	root := graph.New("root", "1").State("input", "").State("xs", "").State("vs", "").
		Map("each", "xs", "item", "item", "idx", 1, 0, "vs").
		InitStateValue("xs", jraw([]int{0, 1, 2, 3})).StartFrom("each").OutputKey("vs").Build()
	open := func() *kernelgraph.Workflow {
		s, err := sqlite.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return compile(t, root, kernelgraph.Options{Funcs: map[string]graph.Func{"work": work}, Checkpointer: s,
			Graphs: func(string) (graph.Graph, bool) { return item, true }})
	}
	if _, err := open().Run(ctx, "t", ""); err == nil {
		t.Fatal("expected the item failure")
	}
	if runs.Load() != 2 { // items 0 and 1 finished, 2 failed (sequential: 3 never started)
		t.Fatalf("runs before = %d", runs.Load())
	}
	fail.Store(false)
	res, err := open().Continue(ctx, "t") // a new process on the same file
	if err != nil || string(res.Output) != "[0,10,20,30]" {
		t.Fatalf("%+v %v", res, err)
	}
	if runs.Load() != 4 { // finished items were not re-run
		t.Fatalf("runs after = %d (finished items re-ran)", runs.Load())
	}
}

type echoExec struct{}

func (echoExec) Execute(_ context.Context, _ graph.Graph, node string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	return jraw(string(n.Kind) + ":" + node), nil
}

func TestExecutorNodes(t *testing.T) {
	g := graph.New("ex", "1").State("input", "").State("m", "").State("t", "").
		Model("ask", "summarize {{input}}", "m", nil, graph.Edge{To: "use"}).
		Tool("use", "search", jraw(map[string]string{"q": "{{m}}"}), "t").
		StartFrom("ask").OutputKey("t").Build()
	if _, err := compile(t, g, kernelgraph.Options{}).Run(ctx, "t", "x"); err == nil || !strings.Contains(err.Error(), "needs an Executor") {
		t.Fatalf("without executor: %v", err)
	}
	res, err := compile(t, g, kernelgraph.Options{Exec: echoExec{}}).Run(ctx, "t", "x")
	if err != nil || res.Text != "tool:use" || string(res.State["m"]) != `"model:ask"` {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestNodeCacheMatchesEngineRules(t *testing.T) {
	var computeRuns, readRuns, writeRuns atomic.Int32
	read := tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			readRuns.Add(1)
			return tool.TextResult(`"r"`, false), nil
		})
	write := tool.Func(tool.Spec{Name: "save", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			writeRuns.Add(1)
			return tool.TextResult(`"w"`, false), nil
		})
	g := graph.New("cached", "1").State("input", "").State("a", "").State("b", "").State("c", "").
		Compute("calc", "calc", "a", graph.Edge{To: "look"}).
		Tool("look", "lookup", json.RawMessage(`{"q":"{{input}}"}`), "b", graph.Edge{To: "save"}).
		Tool("save", "save", json.RawMessage(`{}`), "c").
		StartFrom("calc").OutputKey("c").Build()
	for _, n := range []string{"calc", "look", "save"} {
		nd := g.Nodes[n]
		nd.Cache = &graph.CachePolicy{TTL: "1h"}
		g.Nodes[n] = nd
	}
	wf := compile(t, g, kernelgraph.Options{
		Funcs: map[string]graph.Func{"calc": func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
			computeRuns.Add(1)
			return jraw(42), nil
		}},
		Exec:  kernelgraph.Std{Tools: []tool.Tool{read, write}},
		Cache: runtime.NewMemNodeCache(100), // the engine's cache fits
	})
	for _, thread := range []string{"t1", "t2"} {
		if _, err := wf.Run(ctx, thread, "same input"); err != nil {
			t.Fatal(err)
		}
	}
	if computeRuns.Load() != 1 || readRuns.Load() != 1 || writeRuns.Load() != 2 {
		t.Fatalf("compute=%d read=%d write=%d (want 1, 1, 2: side effects are never cached)", computeRuns.Load(), readRuns.Load(), writeRuns.Load())
	}
	if _, err := wf.Run(ctx, "t3", "other input"); err != nil || readRuns.Load() != 2 || computeRuns.Load() != 2 {
		t.Fatalf("different input must miss: compute=%d read=%d %v", computeRuns.Load(), readRuns.Load(), err)
	}
}

// Graph node names are free-form (the platform compiles internal "__…"
// nodes); the kernel's reserved names never leak into them.
func TestInternalNodeNames(t *testing.T) {
	g := graph.New("internal", "1").State("input", "").State("a", "").
		Compute("__ans_end2", "f", "a").StartFrom("__ans_end2").OutputKey("a").Build()
	res, err := compile(t, g, kernelgraph.Options{Funcs: map[string]graph.Func{"f": set("ok")}}).Run(ctx, "t", "")
	if err != nil || res.Text != "ok" {
		t.Fatalf("%+v %v", res, err)
	}
}
