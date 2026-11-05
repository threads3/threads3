package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func flaky(failures int32, calls *atomic.Int32) graph.Func {
	return func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		if calls.Add(1) <= failures {
			return nil, errors.New("transient")
		}
		return jraw("ok"), nil
	}
}

func countEvents(t *testing.T, e *runtime.Engine, runID, typ string) int {
	t.Helper()
	evs, _ := e.ReadEvents(context.Background(), runID, 0, 1000)
	n := 0
	for _, ev := range evs {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

// Design 22 F1: a node retries with backoff and the run succeeds.
func TestGraphNodeRetry(t *testing.T) {
	var calls atomic.Int32
	g := graph.New("retry", "1").State("input", "").State("out", "").
		Compute("n", "flaky", "out").StartFrom("n").OutputKey("out").Build()
	n := g.Nodes["n"]
	n.Retry = &graph.RetryPolicy{MaxAttempts: 3, BackoffMS: 1}
	g.Nodes["n"] = n
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"retry": g}, map[string]graph.Func{"flaky": flaky(2, &calls)}, nil)
	ref := submitGraph(t, e, graphDef("retry"), "go")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if calls.Load() != 3 || countEvents(t, e, ref.RunID, runtime.EventGraphNodeRetry) != 2 {
		t.Fatalf("calls %d retries %d", calls.Load(), countEvents(t, e, ref.RunID, runtime.EventGraphNodeRetry))
	}
	// attempts exhausted without a route: the run fails
	calls.Store(0)
	e2 := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"retry": g}, map[string]graph.Func{"flaky": flaky(5, &calls)}, nil)
	ref = submitGraph(t, e2, graphDef("retry"), "go")
	mustTerminal(t, e2, ref.RunID, store.RunFailed)
	if calls.Load() != 3 {
		t.Fatalf("attempts: %d", calls.Load())
	}
}

// A timed-out node is routed by on_error: the error lands in state and
// the run continues on the fallback node.
func TestGraphNodeTimeoutAndErrorRoute(t *testing.T) {
	slow := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		time.Sleep(3 * time.Second) // ignores ctx
		return jraw("late"), nil
	}
	g := graph.New("to", "1").State("input", "").State("out", "").State("err", "").
		Compute("slow", "slow", "out").Compute("fallback", "fb", "out").
		StartFrom("slow").OutputKey("out").Build()
	n := g.Nodes["slow"]
	n.Timeout = "1s"
	n.OnError = &graph.ErrorRoute{To: "fallback", Key: "err"}
	g.Nodes["slow"] = n
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"to": g}, map[string]graph.Func{"slow": slow, "fb": setFn("handled")}, nil)
	start := time.Now()
	ref := submitGraph(t, e, graphDef("to"), "go")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if time.Since(start) > 2800*time.Millisecond {
		t.Fatalf("timeout not applied (%s)", time.Since(start))
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "handled" {
		t.Fatalf("result %q", v.Record.Result)
	}
	var ev map[string]string
	_ = json.Unmarshal(stateVal(t, v, "err"), &ev)
	if ev["node"] != "slow" || ev["code"] != "timeout" {
		t.Fatalf("err state: %v", ev)
	}
}

// Graph defaults route every failure; nodes inside a parallel branch use
// their branch graph's defaults.
func TestGraphDefaultsAndNestedRoute(t *testing.T) {
	boom := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("boom")
	}
	br := graph.New("br", "1").State("input", "").State("v", "").State("why", "").
		Compute("b1", "boom", "v").Compute("b2", "rescue", "v").StartFrom("b1").OutputKey("v").Build()
	br.Defaults = &graph.NodeDefaults{OnError: &graph.ErrorRoute{To: "b2", Key: "why"}}
	main := graph.New("main", "1").State("input", "").State("v", "").State("res", "").
		Parallel("p", []string{"br"}, "").Compute("fail", "boom", "res").
		StartFrom("p").OutputKey("v").Build()
	p := main.Nodes["p"]
	p.Next = []graph.Edge{{To: "fail"}}
	main.Nodes["p"] = p
	main.Defaults = &graph.NodeDefaults{OnError: &graph.ErrorRoute{To: graph.END}}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"main": main, "br": br}, map[string]graph.Func{"boom": boom, "rescue": setFn("rescued")}, nil)
	ref := submitGraph(t, e, graphDef("main"), "go")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "rescued" {
		t.Fatalf("result %q (state %v)", v.Record.Result, v.Graph.State)
	}
}

// A tool node's retry dispatches a fresh call; a denied call is never retried.
func TestGraphToolNodeRetry(t *testing.T) {
	var n atomic.Int32
	tl := funcTool("flip", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		if n.Add(1) == 1 {
			return tool.TextResult("first fails", true), nil
		}
		return tool.TextResult("fine", false), nil
	})
	g := graph.New("tl", "1").State("input", "").State("out", "").
		Tool("t", "flip", json.RawMessage(`{}`), "out").StartFrom("t").OutputKey("out").Build()
	node := g.Nodes["t"]
	node.Retry = &graph.RetryPolicy{MaxAttempts: 2, BackoffMS: 1}
	g.Nodes["t"] = node
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t, tl),
		map[string]graph.Graph{"tl": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("tl", "flip"), "go")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Calls) != 2 || v.Calls[0].CallID == v.Calls[1].CallID {
		t.Fatalf("calls: %+v", v.Calls)
	}
}

func TestGraphPolicyValidation(t *testing.T) {
	base := func() graph.Graph {
		return graph.New("v", "1").State("input", "").State("out", "").
			Compute("c", "f", "out").Interrupt("i", "out").StartFrom("c").OutputKey("out").Build()
	}
	reg := graph.Registry{Funcs: map[string]graph.Func{"f": setFn("x")}}
	for name, mut := range map[string]func(*graph.Graph){
		"retry on interrupt": func(g *graph.Graph) {
			n := g.Nodes["i"]
			n.Retry = &graph.RetryPolicy{MaxAttempts: 2}
			g.Nodes["i"] = n
		},
		"too many attempts": func(g *graph.Graph) {
			n := g.Nodes["c"]
			n.Retry = &graph.RetryPolicy{MaxAttempts: 9}
			g.Nodes["c"] = n
		},
		"bad timeout":   func(g *graph.Graph) { n := g.Nodes["c"]; n.Timeout = "5ms"; g.Nodes["c"] = n },
		"unknown route": func(g *graph.Graph) { n := g.Nodes["c"]; n.OnError = &graph.ErrorRoute{To: "nope"}; g.Nodes["c"] = n },
		"dotted key": func(g *graph.Graph) {
			n := g.Nodes["c"]
			n.OnError = &graph.ErrorRoute{To: graph.END, Key: "out.x"}
			g.Nodes["c"] = n
		},
		"unbounded error loop": func(g *graph.Graph) { n := g.Nodes["c"]; n.OnError = &graph.ErrorRoute{To: "c"}; g.Nodes["c"] = n },
	} {
		g := base()
		mut(&g)
		if err := graph.Validate(g, reg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	g := base()
	n := g.Nodes["c"]
	n.OnError = &graph.ErrorRoute{To: graph.END, Key: "out"}
	n.Retry, n.Timeout = &graph.RetryPolicy{MaxAttempts: 3}, "30s"
	g.Nodes["c"] = n
	if err := graph.Validate(g, reg); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	if plain := base(); !strings.Contains(string(jraw(plain)), `"Nodes"`) || strings.Contains(string(jraw(plain)), "retry") {
		t.Fatal("new fields must be omitted when unset (digests unchanged)")
	}
	_ = schema.CodeInternal
}

// Design 22 F2: a rejection can carry the reviewer's reason to the model.
func TestRejectWithMessage(t *testing.T) {
	ran := false
	write := funcTool("write_note", tool.EffectExternalWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		ran = true
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "write_note", json.RawMessage(`{}`))}, {Message: textMsg("done")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t, write))
	ctx := context.Background()
	ref, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: suggestDef("write_note"), Input: runtime.TextInput("go")})
	waitFor(t, "approval", func() bool { v, _ := e.Get(ctx, ref.RunID); return len(v.Pending) == 1 })
	if err := e.Decide(ctx, runtime.Decision{CallID: "c1", Message: strings.Repeat("x", 2001)}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("long message: %v", err)
	}
	if err := e.Decide(ctx, runtime.Decision{CallID: "c1", Message: "use the draft folder instead"}); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	if ran || v.Calls[0].Result == nil || !strings.Contains(v.Calls[0].Result.Content[0].Text, "denied by the user: use the draft folder instead") {
		t.Fatalf("result: %+v ran %v", v.Calls[0].Result, ran)
	}
}

// Design 22 F3: a cached node reuses its output for the same inputs.
func TestGraphNodeCache(t *testing.T) {
	var calls atomic.Int32
	count := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		return jraw("computed"), nil
	}
	g := graph.New("c", "1").State("input", "").State("out", "").
		Compute("n", "count", "out").StartFrom("n").OutputKey("out").Build()
	n := g.Nodes["n"]
	n.Cache = &graph.CachePolicy{TTL: "1h"}
	g.Nodes["n"] = n
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"c": g}, map[string]graph.Func{"count": count}, nil)
	for _, in := range []string{"same", "same", "other"} {
		ref := submitGraph(t, e, graphDef("c"), in)
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	}
	if calls.Load() != 2 {
		t.Fatalf("computed %d times, want 2 (one cache hit)", calls.Load())
	}
	bad := g
	bn := bad.Nodes["n"]
	bn.Cache = &graph.CachePolicy{TTL: "1ms"}
	bad.Nodes = map[string]graph.Node{"n": bn}
	if err := graph.Validate(bad, graph.Registry{Funcs: map[string]graph.Func{"count": count}}); err == nil {
		t.Fatal("ttl below 1s accepted")
	}
}
