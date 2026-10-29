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
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func twoModelCfg(t *testing.T, m1, m2 model.Model, graphs map[string]graph.Graph, funcs map[string]graph.Func) runtime.Config {
	t.Helper()
	return runtime.Config{
		Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m1, "second": m2},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: graphs, Funcs: funcs,
	}
}

func TestGraphModelNodeUsesItsOwnModel(t *testing.T) {
	m1 := fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "first"}, Steps: []fake.Step{{Message: textMsg("from-first")}}})
	m2 := fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "second"}, Steps: []fake.Step{{Message: textMsg("from-second")}}})
	g := graph.New("two", "1").State("input", "").State("a", "").State("b", "").
		Model("n1", "plain {{input}}", "a", nil).
		Model("n2", "special {{a}}", "b", nil).
		Edge("n1", "n2", nil).
		StartFrom("n1").OutputKey("b").Build()
	n2 := g.Nodes["n2"]
	n2.Model = "second"
	g.Nodes["n2"] = n2
	e, err := runtime.New(context.Background(), twoModelCfg(t, m1, m2, map[string]graph.Graph{"two": g}, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref := submitGraph(t, e, graphDef("two"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "from-second" || string(stateVal(t, v, "a")) != `"from-first"` {
		t.Fatalf("result %q, a=%s", v.Record.Result, stateVal(t, v, "a"))
	}
	if len(m1.Requests()) != 1 || len(m2.Requests()) != 1 {
		t.Fatalf("calls: default %d, second %d (want 1 and 1)", len(m1.Requests()), len(m2.Requests()))
	}
	if !strings.Contains(m2.Requests()[0].Messages[0].Content[0].Text, "special") {
		t.Fatal("the second model got the wrong prompt")
	}
}

func TestEngineValidateGraphChecksNodeModels(t *testing.T) {
	m := fake.New(fake.Config{})
	e, err := runtime.New(context.Background(), twoModelCfg(t, m, m, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	build := func(model string) graph.Graph {
		g := graph.New("v", "1").State("input", "").State("o", "").Model("n", "x {{input}}", "o", nil).StartFrom("n").OutputKey("o").Build()
		n := g.Nodes["n"]
		n.Model = model
		g.Nodes["n"] = n
		return g
	}
	if err := e.ValidateGraph(build("second"), nil); err != nil {
		t.Fatalf("registered model rejected: %v", err)
	}
	if err := e.ValidateGraph(build(""), nil); err != nil {
		t.Fatalf("default model rejected: %v", err)
	}
	if err := e.ValidateGraph(build("ghost"), nil); err == nil || !strings.Contains(err.Error(), "unknown model") {
		t.Fatalf("unknown model accepted: %v", err)
	}
}

func nestedGraphs() map[string]graph.Graph {
	c1 := graph.New("c1", "1").State("input", "").State("r", "").Compute("x", "c1f", "r").StartFrom("x").OutputKey("r").Build()
	c2 := graph.New("c2", "1").State("input", "").State("r", "").Compute("x", "c2f", "r").StartFrom("x").OutputKey("r").Build()
	bA := graph.New("bA", "1").State("input", "").State("r", graph.ReducerAppend).
		Parallel("pp", []string{"c1", "c2"}, "").StartFrom("pp").OutputKey("r").Build()
	bB := graph.New("bB", "1").State("input", "").State("r", "").Compute("x", "bbf", "r").StartFrom("x").OutputKey("r").Build()
	outer := graph.New("outer", "1").State("input", "").State("r", graph.ReducerAppend).
		Parallel("p", []string{"bA", "bB"}, "").StartFrom("p").OutputKey("r").Build()
	return map[string]graph.Graph{"outer": outer, "bA": bA, "bB": bB, "c1": c1, "c2": c2}
}

func TestGraphNestedParallelTwoLevels(t *testing.T) {
	funcs := map[string]graph.Func{"c1f": setFn("A1"), "c2f": setFn("A2"), "bbf": setFn("B")}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), nestedGraphs(), funcs, nil)
	ref := submitGraph(t, e, graphDef("outer"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	got := string(stateVal(t, v, "r"))
	for _, want := range []string{"A1", "A2", "B"} {
		if !strings.Contains(got, want) {
			t.Fatalf("r = %s lacks %s", got, want)
		}
	}
	// the inner branch steps carry both prefixes
	deep := false
	for _, s := range v.Graph.Steps {
		if strings.Count(s.StepKey, "p:") >= 2 {
			deep = true
		}
	}
	if !deep {
		t.Fatalf("no two-level step keys: %+v", v.Graph.Steps)
	}
}

func TestGraphNestedParallelRecoversMidInnerBranch(t *testing.T) {
	var c1calls atomic.Int32
	entered := make(chan struct{}, 1)
	funcs := map[string]graph.Func{
		"c1f": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
			if c1calls.Add(1) == 1 {
				entered <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return jraw("A1"), nil
		},
		"c2f": setFn("A2"), "bbf": setFn("B"),
	}
	cfg := runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(), Graphs: nestedGraphs(), Funcs: funcs,
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := submitGraph(t, e1, graphDef("outer"), "hi")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("inner branch never started")
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ := e2.Get(context.Background(), ref.RunID)
	got := string(stateVal(t, v, "r"))
	for _, want := range []string{"A1", "A2", "B"} {
		if !strings.Contains(got, want) {
			t.Fatalf("after recovery r = %s lacks %s", got, want)
		}
	}
	if c1calls.Load() != 2 {
		t.Fatalf("c1 executions = %d, want 2", c1calls.Load())
	}
}

// hangModel blocks every call until the request context ends.
type hangModel struct{ entered chan struct{} }

func (m *hangModel) Info() model.Info { return model.Info{Provider: "hang", Model: "hang"} }
func (m *hangModel) Capabilities() model.Capabilities {
	return model.Capabilities{}
}
func (m *hangModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	select {
	case m.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func stepStatuses(t *testing.T, e *runtime.Engine, runID string) map[string]string {
	t.Helper()
	v, err := e.Get(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, s := range v.Graph.Steps {
		out[s.StepKey] = s.Status
	}
	return out
}

func TestCancelClosesNestedInFlightGraphSteps(t *testing.T) {
	hm := &hangModel{entered: make(chan struct{}, 1)}
	llm := graph.New("llm", "1").State("input", "").State("r", "").Model("m", "x {{input}}", "r", nil).StartFrom("m").OutputKey("r").Build()
	fast := graph.New("fast", "1").State("input", "").State("r", "").Compute("c", "fastf", "r").StartFrom("c").OutputKey("r").Build()
	inner := graph.New("inner", "1").State("input", "").State("r", graph.ReducerAppend).
		Parallel("pp", []string{"llm", "fast"}, "").StartFrom("pp").OutputKey("r").Build()
	other := graph.New("other", "1").State("input", "").State("r", "").Compute("c", "fastf", "r").StartFrom("c").OutputKey("r").Build()
	outer := graph.New("outer", "1").State("input", "").State("r", graph.ReducerAppend).
		Parallel("p", []string{"inner", "other"}, "").StartFrom("p").OutputKey("r").Build()
	e := graphEngine(t, testStore(t), hm, regWith(t),
		map[string]graph.Graph{"outer": outer, "inner": inner, "llm": llm, "fast": fast, "other": other},
		map[string]graph.Func{"fastf": setFn("ok")}, nil)
	ref := submitGraph(t, e, graphDef("outer"), "hi")
	select {
	case <-hm.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the model node never started")
	}
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
	var cancelled int
	for key, st := range stepStatuses(t, e, ref.RunID) {
		if st == store.GraphStepRunning || st == store.GraphStepWaiting {
			t.Errorf("step %s is still %s after the run ended", key, st)
		}
		if st == store.GraphStepCancelled {
			cancelled++
		}
	}
	if cancelled < 2 { // the in-flight model node and the parallel nodes above it
		t.Fatalf("cancelled steps = %d: %v", cancelled, stepStatuses(t, e, ref.RunID))
	}
	// watchers were told
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	seen := false
	for _, ev := range evs {
		if strings.Contains(string(ev.Data), `"status":"cancelled"`) && strings.Contains(string(ev.Data), `"step_key"`) {
			seen = true
		}
	}
	if !seen {
		t.Fatal("no per-step cancelled event")
	}
}

func TestCancelWhileAnInterruptIsWaiting(t *testing.T) {
	g := graph.New("iq2", "1").State("input", "").State("answer", "").Interrupt("ask", "answer").StartFrom("ask").OutputKey("answer").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), map[string]graph.Graph{"iq2": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("iq2"), "hi")
	v, err := e.Wait(context.Background(), ref.RunID)
	if err != nil || v.Record.Status != store.RunWaiting {
		t.Fatalf("wait: %v %+v", err, v.Record)
	}
	if st := stepStatuses(t, e, ref.RunID)["ask#1"]; st != store.GraphStepWaiting {
		t.Fatalf("before cancel: %s", st)
	}
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
	if st := stepStatuses(t, e, ref.RunID)["ask#1"]; st != store.GraphStepCancelled {
		t.Fatalf("after cancel: %s", st)
	}
}

func TestFinishedRunsLeaveNoOpenSteps(t *testing.T) {
	// a failing run (compute error) closes out too
	g := graph.New("bad", "1").State("input", "").State("o", "").Compute("c", "boom", "o").StartFrom("c").OutputKey("o").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), map[string]graph.Graph{"bad": g},
		map[string]graph.Func{"boom": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
			return nil, context.DeadlineExceeded
		}}, nil)
	ref := submitGraph(t, e, graphDef("bad"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunFailed)
	for key, st := range stepStatuses(t, e, ref.RunID) {
		if st == store.GraphStepRunning || st == store.GraphStepWaiting {
			t.Errorf("step %s is %s on a failed run", key, st)
		}
	}
}

// delayModel waits before every call.
type delayModel struct {
	model.Model
	d time.Duration
}

func (m delayModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	select {
	case <-time.After(m.d):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return m.Model.Stream(ctx, req)
}

func TestGraphRunsAccumulateActiveTime(t *testing.T) {
	g := graph.New("at", "1").State("input", "").State("a", "").Model("m", "x {{input}}", "a", nil).StartFrom("m").OutputKey("a").Build()
	slow := delayModel{fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("done")}}}), 250 * time.Millisecond}
	e := graphEngine(t, testStore(t), slow, regWith(t), map[string]graph.Graph{"at": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("at"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.ActiveTime < 200*time.Millisecond || v.Record.ActiveTime > 5*time.Second {
		t.Fatalf("ActiveTime = %s, want ≥ 200ms", v.Record.ActiveTime)
	}
}

func TestGraphMaxActiveTimeStopsALoop(t *testing.T) {
	g := graph.New("loop", "1").State("input", "").State("o", "").
		Compute("c", "nap", "o", graph.Edge{To: "c"}).MaxVisits("c", 200).StartFrom("c").OutputKey("o").Build()
	nap := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		time.Sleep(40 * time.Millisecond)
		return jraw("x"), nil
	}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), map[string]graph.Graph{"loop": g}, map[string]graph.Func{"nap": nap}, nil)
	def := graphDef("loop")
	def.Budget.MaxActiveTime = 300 * time.Millisecond
	ref := submitGraph(t, e, def, "hi")
	mustTerminal(t, e, ref.RunID, store.RunFailed)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Error == nil || v.Record.Error.Code != schema.CodeBudgetExhausted || !strings.Contains(v.Record.Error.Message, "max_active_time") {
		t.Fatalf("error: %+v", v.Record.Error)
	}
	if v.Record.ActiveTime < 300*time.Millisecond {
		t.Fatalf("ActiveTime = %s", v.Record.ActiveTime)
	}
}

// Graph model nodes go through the agent's middleware like agent turns:
// before_model shapes the request, after_model edits the output and can
// send it back, a fail-closed failure fails the node.
func TestGraphModelNodesRunMiddleware(t *testing.T) {
	build := func(t *testing.T, mw runtime.Middleware, steps ...fake.Step) (*runtime.Engine, *fake.Model) {
		m := fake.New(fake.Config{Steps: steps})
		g := graph.New("one", "1").State("input", "").State("a", "").
			Model("n", "summarize {{input}}", "a", nil).StartFrom("n").OutputKey("a").Build()
		cfg := twoModelCfg(t, m, m, map[string]graph.Graph{"one": g}, nil)
		cfg.Middleware = []runtime.Middleware{mw}
		e, err := runtime.New(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { e.Close() })
		return e, m
	}
	shape := &runtime.FuncMiddleware{ID: "shape",
		BeforeModelFn: func(ctx context.Context, c *runtime.ModelCall) error {
			c.Request.System = "be brief"
			return nil
		},
		AfterModelFn: func(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
			if strings.Contains(msg.Content[0].Text, "draft") {
				c.Retry("shape", "not final")
				return nil
			}
			msg.Content[0].Text = strings.ReplaceAll(msg.Content[0].Text, "13800138000", "***")
			return nil
		}}
	e, m := build(t, shape, fake.Step{Message: textMsg("draft")}, fake.Step{Message: textMsg("call 13800138000")})
	ref := submitGraph(t, e, graphDef("one"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	reqs := m.Requests()
	if v.Record.Result != "call ***" || len(reqs) != 2 || reqs[0].System != "be brief" ||
		!strings.Contains(reqs[1].Messages[len(reqs[1].Messages)-1].Content[0].Text, "not final") {
		t.Fatalf("result %q, %d requests", v.Record.Result, len(reqs))
	}
	closed := &runtime.FuncMiddleware{ID: "guard", Fail: runtime.FailClosed,
		AfterModelFn: func(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
			return errors.New("reviewer down")
		}}
	e, _ = build(t, closed, fake.Step{Message: textMsg("secret")})
	ref = submitGraph(t, e, graphDef("one"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunFailed)
	v, _ = e.Get(context.Background(), ref.RunID)
	if strings.Contains(v.Record.Result, "secret") {
		t.Fatalf("a fail-closed node must not output the reply: %q", v.Record.Result)
	}
}
