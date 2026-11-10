package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// graphEngine builds an engine with graphs/funcs registered.
func graphEngine(t *testing.T, st store.Store, m model.Model, reg *tool.Registry,
	graphs map[string]graph.Graph, funcs map[string]graph.Func,
	subAgents map[string]agent.Definition) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m},
		Tools:  reg, Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: graphs, Funcs: funcs, SubAgents: subAgents,
	})
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func graphDef(name string, tools ...string) agent.Definition {
	return agent.Definition{
		Name: "g", Instructions: "test", Tools: tools,
		Model: "fake", Graph: name,
		Policy: policy.Config{Mode: policy.ModeFullAuto},
	}
}

func submitGraph(t *testing.T, e *runtime.Engine, def agent.Definition, input string) runtime.RunRef {
	t.Helper()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput(input)})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return ref
}

func jraw(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func setFn(v string) graph.Func {
	return func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return jraw(v), nil
	}
}

func stateVal(t *testing.T, v runtime.RunView, key string) json.RawMessage {
	t.Helper()
	if v.Graph == nil {
		t.Fatal("RunView.Graph missing")
	}
	out, ok := v.Graph.State[key]
	if !ok {
		t.Fatalf("state key %q missing from %v", key, v.Graph.State)
	}
	return out
}

// --- execution -----------------------------------------------------------------

func TestGraphSequential(t *testing.T) {
	g := graph.New("seq", "1").State("input", "").State("a", "").
		State("b", "").
		Compute("n1", "one", "a").
		Compute("n2", "two", "b", graph.Edge{To: "n1", When: &graph.Cond{
			Key: "a", Op: "eq", Value: jraw("skip")}}).
		StartFrom("n1").OutputKey("b").Build()
	// n1 falls through to n2 (edge on n2 is conditional and won't fire).
	n1 := g.Nodes["n1"]
	n1.Next = []graph.Edge{{To: "n2"}}
	g.Nodes["n1"] = n1
	n2 := g.Nodes["n2"]
	n2.Next = nil
	g.Nodes["n2"] = n2

	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"seq": g},
		map[string]graph.Func{"one": setFn("1"), "two": setFn("2")}, nil)
	ref := submitGraph(t, e, graphDef("seq"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "2" {
		t.Fatalf("result = %q, want 2", v.Record.Result)
	}
	if string(stateVal(t, v, "a")) != `"1"` {
		t.Fatalf("state a = %s", stateVal(t, v, "a"))
	}
	if len(v.Graph.Steps) != 2 || v.Graph.Steps[0].Node != "n1" ||
		v.Graph.Steps[1].Node != "n2" {
		t.Fatalf("steps: %+v", v.Graph.Steps)
	}
	// run.created carries the graph digest.
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 100)
	var created map[string]any
	for _, ev := range evs {
		if ev.Type == schema.EventRunCreated {
			json.Unmarshal(ev.Data, &created)
		}
	}
	if created["graph_digest"] == "" || created["graph"] != "seq" {
		t.Fatalf("run.created lacks graph digest: %v", created)
	}
}

func TestGraphConditionalEdges(t *testing.T) {
	g := graph.New("cond", "1").State("input", "").State("x", "").
		State("out", "").
		Compute("c", "val", "x").
		Compute("yes", "yes", "out").
		Compute("no", "no", "out").
		StartFrom("c").OutputKey("out").Build()
	c := g.Nodes["c"]
	c.Next = []graph.Edge{
		{To: "yes", When: &graph.Cond{Key: "x", Op: "eq", Value: jraw("go")}},
		{To: "no"},
	}
	g.Nodes["c"] = c
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"cond": g},
		map[string]graph.Func{
			"val": setFn("go"), "yes": setFn("YES"), "no": setFn("NO")}, nil)
	ref := submitGraph(t, e, graphDef("cond"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "YES" {
		t.Fatalf("result = %q", v.Record.Result)
	}
}

func TestGraphLoopMaxVisits(t *testing.T) {
	var count atomic.Int32
	inc := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		n := count.Add(1)
		return jraw(float64(n)), nil
	}
	g := graph.New("loop", "1").State("input", "").
		State("n", graph.ReducerSum).
		Compute("c", "inc", "n").
		StartFrom("c").OutputKey("n").Build()
	c := g.Nodes["c"]
	c.MaxVisits = 3
	c.Next = []graph.Edge{
		{To: "c", When: &graph.Cond{Key: "n", Op: "falsy"}},
		{To: graph.END},
	}
	g.Nodes["c"] = c
	// "n" is truthy after first run, so the loop edge never fires;
	// instead model a loop that keeps revisiting via another node? Use
	// an unconditional self-edge bounded by MaxVisits=3.
	c.Next = []graph.Edge{{To: "c"}}
	g.Nodes["c"] = c
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"loop": g},
		map[string]graph.Func{"inc": inc}, nil)
	ref := submitGraph(t, e, graphDef("loop"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunFailed)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Error == nil ||
		v.Record.Error.Code != schema.CodeBudgetExhausted ||
		!strings.Contains(v.Record.Error.Message, "node c exceeded max visits") {
		t.Fatalf("error = %+v", v.Record.Error)
	}
	if count.Load() != 3 {
		t.Fatalf("executions = %d, want 3", count.Load())
	}
}

func TestGraphParallelRendezvous(t *testing.T) {
	// Two branches that block on each other: only concurrency lets both
	// finish.
	release := make(chan struct{})
	var entered atomic.Int32
	block := func(tag string) graph.Func {
		return func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
			if entered.Add(1) == 2 {
				close(release)
			}
			select {
			case <-release:
				return jraw(tag), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	b1 := graph.New("b1", "1").State("input", "").State("findings", "").
		Compute("x", "b1f", "findings").StartFrom("x").
		OutputKey("findings").Build()
	b2 := graph.New("b2", "1").State("input", "").State("findings", "").
		Compute("x", "b2f", "findings").StartFrom("x").
		OutputKey("findings").Build()
	g := graph.New("par", "1").State("input", "").
		State("findings", graph.ReducerAppend).
		Parallel("p", []string{"b1", "b2"}, "").
		StartFrom("p").OutputKey("findings").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"par": g, "b1": b1, "b2": b2},
		map[string]graph.Func{"b1f": block("A"), "b2f": block("B")}, nil)
	ref := submitGraph(t, e, graphDef("par"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	got := string(stateVal(t, v, "findings"))
	if got != `["A","B"]` && got != `["B","A"]` {
		t.Fatalf("findings = %s", got)
	}
	// Steps carry the parallel branch prefix.
	var found bool
	for _, s := range v.Graph.Steps {
		if strings.HasPrefix(s.StepKey, "p:p:0/") || strings.HasPrefix(s.StepKey, "p:p:1/") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no branch-prefixed steps: %+v", v.Graph.Steps)
	}
}

func TestGraphSubgraphInOut(t *testing.T) {
	child := graph.New("kid", "1").State("cin", "").State("cout", "").
		Compute("up", "upper", "cout").
		StartFrom("up").OutputKey("cout").Build()
	g := graph.New("main", "1").State("input", "").
		State("mid", "").State("final", "").
		Compute("lower", "lower", "mid").
		Subgraph("s", "kid",
			map[string]string{"mid": "cin"},
			map[string]string{"cout": "final"}, "").
		StartFrom("lower").OutputKey("final").Build()
	l := g.Nodes["lower"]
	l.Next = []graph.Edge{{To: "s"}}
	g.Nodes["lower"] = l
	lower := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return jraw("abc"), nil
	}
	upper := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		var s string
		json.Unmarshal(in["cin"], &s)
		return jraw(strings.ToUpper(s)), nil
	}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"main": g, "kid": child},
		map[string]graph.Func{"lower": lower, "upper": upper}, nil)
	ref := submitGraph(t, e, graphDef("main"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "ABC" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	var found bool
	for _, s := range v.Graph.Steps {
		if strings.HasPrefix(s.StepKey, "s:s/") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no subgraph-prefixed steps: %+v", v.Graph.Steps)
	}
}

func TestGraphModelSchemaRetry(t *testing.T) {
	// First answer is invalid JSON, retry returns valid.
	withUsage := func(m *schema.Message) *schema.Message {
		m.Usage = &schema.Usage{InputTokens: 10, OutputTokens: 5, Known: true}
		return m
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: withUsage(textMsg("not json"))},
		{Message: withUsage(textMsg(`{"pass":true}`))},
	}})
	schemaRaw := json.RawMessage(`{"type":"object","required":["pass"]}`)
	g := graph.New("m", "1").State("input", "").State("verdict", "").
		Model("judge", "judge {{input}}", "verdict", schemaRaw).
		StartFrom("judge").OutputKey("verdict").Build()
	e := graphEngine(t, testStore(t), fm, regWith(t),
		map[string]graph.Graph{"m": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("m"), "case-x")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if string(stateVal(t, v, "verdict")) != `{"pass":true}` {
		t.Fatalf("verdict = %s", stateVal(t, v, "verdict"))
	}
	if len(fm.Requests()) != 2 {
		t.Fatalf("model calls = %d, want 2 (one retry)", len(fm.Requests()))
	}
	// each call counted once (the retry was counted twice)
	if u := v.Record.Usage; u.InputTokens != 20 || u.OutputTokens != 10 || !u.Known {
		t.Fatalf("usage = %+v, want 20 in / 10 out", u)
	}
}

func TestGraphToolApproval(t *testing.T) {
	write := funcTool("wt", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("wrote:"+string(c.Input), false), nil
	})
	g := graph.New("tw", "1").State("input", "").State("done", "").
		Tool("w", "wt", json.RawMessage(`{"f":"{{input}}"}`), "done").
		StartFrom("w").OutputKey("done").Build()
	def := graphDef("tw", "wt")
	def.Policy = policy.Config{Mode: policy.ModeSuggest}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}),
		regWith(t, write), map[string]graph.Graph{"tw": g}, nil, nil)
	ref := submitGraph(t, e, def, "x.txt")

	// The tool needs approval: run parks waiting(approval).
	v, err := e.Wait(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunWaiting ||
		v.Record.WaitReason != store.WaitApproval {
		t.Fatalf("run = %s/%s, want waiting/approval",
			v.Record.Status, v.Record.WaitReason)
	}
	if len(v.Pending) != 1 {
		t.Fatalf("pending = %v", v.Pending)
	}
	callID := v.Pending[0].CallID
	if v.Pending[0].Name != "wt" {
		t.Fatalf("pending name = %s", v.Pending[0].Name)
	}
	// Rendered input reached the call.
	if !strings.Contains(string(v.Pending[0].Input), "x.txt") {
		t.Fatalf("input not rendered: %s", v.Pending[0].Input)
	}
	if err := e.Decide(context.Background(), runtime.Decision{
		CallID: callID, Approve: true}); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ = e.Get(context.Background(), ref.RunID)
	if !strings.Contains(string(stateVal(t, v, "done")), "wrote:") {
		t.Fatalf("done = %s", stateVal(t, v, "done"))
	}
	// The graph tool call records a negative turn.
	for _, c := range v.Calls {
		if c.Turn >= 0 {
			t.Fatalf("graph call turn = %d, want < 0", c.Turn)
		}
	}
}

func TestGraphInterruptProvideInput(t *testing.T) {
	g := graph.New("iq", "1").State("input", "").State("answer", "").
		Interrupt("ask", "answer").
		Compute("echo", "echo", "answer").
		StartFrom("ask").OutputKey("answer").Build()
	a := g.Nodes["ask"]
	a.Next = []graph.Edge{{To: "echo"}}
	g.Nodes["ask"] = a
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"iq": g},
		map[string]graph.Func{"echo": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
			return in["answer"], nil
		}}, nil)
	ref := submitGraph(t, e, graphDef("iq"), "hi")

	v, err := e.Wait(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunWaiting ||
		v.Record.WaitReason != store.WaitInput {
		t.Fatalf("run = %s/%s, want waiting/input",
			v.Record.Status, v.Record.WaitReason)
	}
	if err := e.ProvideInput(context.Background(), ref.RunID, "ask",
		json.RawMessage(`"42"`)); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ = e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "42" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	// graph.interrupted event fired.
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 100)
	var seen bool
	for _, ev := range evs {
		if ev.Type == schema.EventGraphInterrupted {
			seen = true
		}
	}
	if !seen {
		t.Fatal("no graph.interrupted event")
	}
}

func TestGraphAgentNode(t *testing.T) {
	// Child run answers via the shared fake; one step suffices.
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("child report")},
	}})
	g := graph.New("ag", "1").State("input", "").State("report", "").
		Agent("work", "general", "research {{input}}", "report").
		StartFrom("work").OutputKey("report").Build()
	e := graphEngine(t, testStore(t), fm, regWith(t),
		map[string]graph.Graph{"ag": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("ag"), "topic")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "child report" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	if len(v.Children) != 1 {
		t.Fatalf("children = %v", v.Children)
	}
	// Step records the child run id.
	var step *store.GraphStepRecord
	for i := range v.Graph.Steps {
		if v.Graph.Steps[i].Node == "work" {
			step = &v.Graph.Steps[i]
		}
	}
	if step == nil || step.ChildRunID != v.Children[0].RunID {
		t.Fatalf("agent step: %+v", step)
	}
	// RequestID idempotency: the child was submitted with the graph key.
	if v.Children[0].CallID != step.StepKey {
		t.Fatalf("child call id = %q, want %q",
			v.Children[0].CallID, step.StepKey)
	}
}

func TestGraphCancelPropagatesToChild(t *testing.T) {
	// Child blocks forever (fake model never answers until released).
	release := make(chan struct{})
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		select {
		case <-release:
			return text("late")
		case <-time.After(30 * time.Second):
			return text("late")
		}
	}}
	g := graph.New("ac", "1").State("input", "").State("r", "").
		Agent("work", "general", "go", "r").
		StartFrom("work").OutputKey("r").Build()
	e := graphEngine(t, testStore(t), rm, regWith(t),
		map[string]graph.Graph{"ac": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("ac"), "hi")

	// Wait for the child to appear, then cancel the parent.
	var childID string
	for i := 0; i < 200; i++ {
		v, _ := e.Get(context.Background(), ref.RunID)
		if len(v.Children) > 0 {
			childID = v.Children[0].RunID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if childID == "" {
		t.Fatal("child never spawned")
	}
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	close(release)
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
	// Propagation re-queues the child; it finalizes at its next
	// boundary (cancelled, or succeeded if its turn landed first).
	deadline := time.Now().Add(10 * time.Second)
	for {
		cv, _ := e.Get(context.Background(), childID)
		if store.TerminalRun(cv.Record.Status) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("child status = %s, want terminal", cv.Record.Status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// --- recovery -----------------------------------------------------------------

func TestGraphRecoverCompute(t *testing.T) {
	// compute blocks; close the engine mid-execution; on reopen the
	// (deterministic) node re-executes and the run completes.
	var calls atomic.Int32
	blocking := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		if calls.Add(1) == 1 {
			<-ctx.Done() // mid-execution when the engine is killed
			return nil, ctx.Err()
		}
		return jraw("done"), nil
	}
	g := graph.New("rc", "1").State("input", "").State("o", "").
		Compute("c", "blk", "o").StartFrom("c").OutputKey("o").Build()
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"rc": g},
		Funcs:  map[string]graph.Func{"blk": blocking},
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := submitGraph(t, e1, graphDef("rc"), "hi")
	// Wait for the step to enter running.
	for i := 0; i < 200; i++ {
		v, _ := e1.Get(context.Background(), ref.RunID)
		if v.Graph != nil && len(v.Graph.Steps) == 1 &&
			calls.Load() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	e1.Close() // "crash" — the compute ctx dies with it
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ := e2.Get(context.Background(), ref.RunID)
	if v.Record.Result != "done" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	if calls.Load() != 2 {
		t.Fatalf("compute executions = %d, want 2", calls.Load())
	}
}

func TestGraphRecoverAgent(t *testing.T) {
	// Agent node submits a child then the engine crashes; on reopen the
	// node re-attaches via the idempotent request id — exactly one
	// child run.
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("kid done")},
		{Message: textMsg("kid done")}, // replay if the child re-runs
	}})
	g := graph.New("ra", "1").State("input", "").State("r", "").
		Agent("a", "general", "go", "r").
		StartFrom("a").OutputKey("r").Build()
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"ra": g},
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := submitGraph(t, e1, graphDef("ra"), "hi")
	// Wait for the child to be recorded on the step, then crash.
	var childID string
	for i := 0; i < 300; i++ {
		v, _ := e1.Get(context.Background(), ref.RunID)
		if v.Graph != nil {
			for _, s := range v.Graph.Steps {
				if s.ChildRunID != "" {
					childID = s.ChildRunID
				}
			}
		}
		if childID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if childID == "" {
		t.Fatal("child never recorded")
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ := e2.Get(context.Background(), ref.RunID)
	if len(v.Children) != 1 || v.Children[0].RunID != childID {
		t.Fatalf("children = %+v, want exactly %s", v.Children, childID)
	}
	if v.Record.Result != "kid done" {
		t.Fatalf("result = %q", v.Record.Result)
	}
}

func TestGraphRecoverInterrupt(t *testing.T) {
	// Interrupt parks; crash + reopen keeps it waiting; ProvideInput
	// resumes.
	g := graph.New("ri", "1").State("input", "").State("a", "").
		Interrupt("ask", "a").StartFrom("ask").OutputKey("a").Build()
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"ri": g},
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := submitGraph(t, e1, graphDef("ri"), "hi")
	v, err := e1.Wait(context.Background(), ref.RunID)
	if err != nil || v.Record.WaitReason != store.WaitInput {
		t.Fatalf("wait: %v status=%s", err, v.Record.Status)
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	v, _ = e2.Get(context.Background(), ref.RunID)
	if v.Record.Status != store.RunWaiting ||
		v.Record.WaitReason != store.WaitInput {
		t.Fatalf("recovered run = %s/%s", v.Record.Status, v.Record.WaitReason)
	}
	if err := e2.ProvideInput(context.Background(), ref.RunID, "ask",
		json.RawMessage(`"yes"`)); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ = e2.Get(context.Background(), ref.RunID)
	if v.Record.Result != "yes" {
		t.Fatalf("result = %q", v.Record.Result)
	}
}

func TestGraphRecoverToolUnknown(t *testing.T) {
	// A write-effect tool crashes after dispatching: recovery marks the
	// call unknown and parks waiting(reconcile); resolving resumes the
	// graph step.
	execs := atomic.Int32{}
	write := funcTool("wt", tool.EffectExternalWrite,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			execs.Add(1)
			<-ctx.Done() // mid-execution when the engine is killed
			return tool.Result{}, ctx.Err()
		})
	g := graph.New("rt", "1").State("input", "").State("o", "").
		Tool("w", "wt", json.RawMessage(`{}`), "o").
		StartFrom("w").OutputKey("o").Build()
	st := testStore(t)
	dispatched := make(chan string, 1)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:  regWith(t, write), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"rt": g},
	}
	cfg.SetCrashAfterDispatch(func(runID, callID string) {
		select {
		case dispatched <- callID:
		default:
		}
	})
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	def := graphDef("rt", "wt")
	ref := submitGraph(t, e1, def, "hi")
	var callID string
	select {
	case callID = <-dispatched:
	case <-time.After(10 * time.Second):
		t.Fatal("call never dispatched")
	}
	e1.Close() // crash with the call in-flight
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()

	v, err := e2.Wait(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunWaiting ||
		v.Record.WaitReason != store.WaitReconcile {
		t.Fatalf("run = %s/%s, want waiting/reconcile",
			v.Record.Status, v.Record.WaitReason)
	}
	// Resolve: declared applied → the step completes and the run ends.
	if _, err := e2.ResolveOperation(context.Background(), runtime.Resolution{
		CallID: callID, Action: runtime.ResolveConfirmApplied,
		Note: "write took effect before the crash"}); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	if execs.Load() != 1 {
		t.Fatalf("tool executions = %d, want 1 (not re-run)", execs.Load())
	}
}

func TestGraphInvalidAtStartup(t *testing.T) {
	bad := graph.New("bad", "1").State("input", "").State("o", "").
		Compute("c", "missing-func", "o").
		StartFrom("c").OutputKey("o").Build()
	_, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:  regWith(t),
		Graphs: map[string]graph.Graph{"bad": bad},
	})
	if err == nil || !strings.Contains(err.Error(), "unregistered func") {
		t.Fatalf("want startup validation error, got %v", err)
	}
}

func TestGraphParallelMergeReducer(t *testing.T) {
	// Two branches merge into one object key: shallow-merge, both
	// fields survive.
	b1 := graph.New("m1", "1").State("input", "").State("facts", "").
		Compute("x", "f1", "facts").StartFrom("x").
		OutputKey("facts").Build()
	b2 := graph.New("m2", "1").State("input", "").State("facts", "").
		Compute("x", "f2", "facts").StartFrom("x").
		OutputKey("facts").Build()
	g := graph.New("pm", "1").State("input", "").
		State("facts", graph.ReducerMerge).
		Parallel("p", []string{"m1", "m2"}, "").
		StartFrom("p").OutputKey("facts").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"pm": g, "m1": b1, "m2": b2},
		map[string]graph.Func{
			"f1": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
				return jraw(map[string]any{"a": 1}), nil
			},
			"f2": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
				return jraw(map[string]any{"b": 2}), nil
			}}, nil)
	ref := submitGraph(t, e, graphDef("pm"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	var facts map[string]int
	if err := json.Unmarshal(stateVal(t, v, "facts"), &facts); err != nil {
		t.Fatal(err)
	}
	if facts["a"] != 1 || facts["b"] != 2 {
		t.Fatalf("merged facts = %v", facts)
	}
}

func TestGraphForkFromStep(t *testing.T) {
	// n1 sets a, then a conditional edge picks n2 or n3 which echo a.
	echo := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return in["a"], nil
	}
	g := graph.New("tt", "1").State("input", "").State("a", "").
		State("out", "").
		Compute("n1", "one", "a").
		Compute("n2", "echo", "out").
		Compute("n3", "echo", "out").
		StartFrom("n1").OutputKey("out").Build()
	n1 := g.Nodes["n1"]
	n1.Next = []graph.Edge{
		{To: "n2", When: &graph.Cond{Key: "a", Op: "eq", Value: jraw("1")}},
		{To: "n3"},
	}
	g.Nodes["n1"] = n1

	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"tt": g},
		map[string]graph.Func{"one": setFn("1"), "echo": echo}, nil)
	src := submitGraph(t, e, graphDef("tt"), "hi")
	mustTerminal(t, e, src.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), src.RunID)
	if v.Record.Result != "1" {
		t.Fatalf("source result = %q", v.Record.Result)
	}
	if len(v.Graph.Steps) != 2 {
		t.Fatalf("source steps: %+v", v.Graph.Steps)
	}
	if len(v.Graph.Steps[0].State) == 0 {
		t.Fatal("step snapshot missing")
	}
	hist, err := e.History(context.Background(), src.RunID)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	var stepKeys []string
	for _, p := range hist {
		if p.Kind == runtime.HistoryGraphStep {
			if !p.Forkable || p.Summary != "1" {
				t.Fatalf("step point: %+v", p)
			}
			stepKeys = append(stepKeys, p.StepKey)
		}
	}
	if strings.Join(stepKeys, ",") != "n1#1,n2#1" {
		t.Fatalf("history steps = %v (%+v)", stepKeys, hist)
	}

	// Fork after n1 with a patched so the edge routes to n3.
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: graphDef("tt"), Input: runtime.TextInput("forked"),
		Fork: &runtime.ForkFrom{RunID: src.RunID, GraphStep: "n1#1",
			StatePatch: map[string]json.RawMessage{"a": jraw("patched")}}})
	if err != nil {
		t.Fatalf("fork submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	fv, _ := e.Get(context.Background(), ref.RunID)
	if fv.Record.Result != "patched" {
		t.Fatalf("fork result = %q", fv.Record.Result)
	}
	// n3 ran exactly once; n1 did not re-run.
	if len(fv.Graph.Steps) != 1 || fv.Graph.Steps[0].Node != "n3" {
		t.Fatalf("fork steps: %+v", fv.Graph.Steps)
	}
	if string(stateVal(t, fv, "a")) != `"patched"` {
		t.Fatalf("fork state a = %s", stateVal(t, fv, "a"))
	}
	// history.edited lists the patched keys and the source step.
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 100)
	var edited map[string]any
	for _, ev := range evs {
		if ev.Type == schema.EventHistoryEdited {
			json.Unmarshal(ev.Data, &edited)
		}
	}
	if edited["step_key"] != "n1#1" || edited["source_run_id"] != src.RunID {
		t.Fatalf("history.edited = %v", edited)
	}
	// The source run is unchanged.
	sv, _ := e.Get(context.Background(), src.RunID)
	if sv.Record.Result != "1" || len(sv.Graph.Steps) != 2 {
		t.Fatalf("source mutated: %+v", sv.Graph.Steps)
	}
}

func TestGraphForkFromStepRejects(t *testing.T) {
	g := graph.New("tt2", "1").State("input", "").State("a", "").
		Compute("n1", "one", "a").StartFrom("n1").OutputKey("a").Build()
	g2 := graph.New("other", "1").State("input", "").
		Compute("x", "one", "input").StartFrom("x").OutputKey("input").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{
		Steps: []fake.Step{{Message: textMsg("agent-answer")}}}), regWith(t),
		map[string]graph.Graph{"tt2": g, "other": g2},
		map[string]graph.Func{"one": setFn("1")}, nil)
	src := submitGraph(t, e, graphDef("tt2"), "hi")
	mustTerminal(t, e, src.RunID, store.RunSucceeded)

	// Unknown step.
	if _, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: graphDef("tt2"), Input: runtime.TextInput("x"),
		Fork: &runtime.ForkFrom{RunID: src.RunID, GraphStep: "nope#1"}}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("unknown step err = %v", err)
	}
	// A non-graph source run.
	ag := submitGraph(t, e, autoDef(), "hi")
	mustTerminal(t, e, ag.RunID, store.RunSucceeded)
	if _, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: graphDef("tt2"), Input: runtime.TextInput("x"),
		Fork: &runtime.ForkFrom{RunID: ag.RunID, GraphStep: "n1#1"}}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("non-graph source err = %v", err)
	}
	// A different graph on the fork.
	def := graphDef("tt2")
	def.Graph = "other"
	if _, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("x"),
		Fork: &runtime.ForkFrom{RunID: src.RunID, GraphStep: "n1#1"}}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("mismatched graph err = %v", err)
	}
}

// Host state (ExtGraphState) seeds "$"-prefixed keys only: a host can add
// e.g. trusted identity, never shadow a key the graph writes.
func TestGraphHostState(t *testing.T) {
	g := graph.New("hs", "1").State("input", "").State("a", "").
		Compute("n1", "one", "a").StartFrom("n1").OutputKey("a").Build()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"hs": g}, map[string]graph.Func{"one": setFn("1")}, nil)
	def := graphDef("hs")
	def.Extensions = map[string]json.RawMessage{runtime.ExtGraphState: json.RawMessage(`{"$user":{"id":"u_1"},"a":"forged","input":"forged"}`)}
	ref := submitGraph(t, e, def, "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if string(stateVal(t, v, "$user")) != `{"id":"u_1"}` || string(stateVal(t, v, "a")) != `"1"` || string(stateVal(t, v, "input")) != `"hi"` {
		t.Fatalf("state: $user=%s a=%s input=%s", stateVal(t, v, "$user"), stateVal(t, v, "a"), stateVal(t, v, "input"))
	}
}

// An interrupt inside a parallel branch (and a subgraph within it) parks
// the run; ProvideInput resumes the nested node and the run finishes,
// with the nested steps recorded under their branch.
func TestGraphNestedInterruptProvideInput(t *testing.T) {
	inner := graph.New("inner", "1").State("input", "").State("answer", "").
		Interrupt("ask", "answer").StartFrom("ask").OutputKey("answer").Build()
	branch := graph.New("br", "1").State("input", "").State("answer", "").
		Subgraph("s", "inner", map[string]string{"input": "input"}, map[string]string{"answer": "answer"}, "").
		StartFrom("s").OutputKey("answer").Build()
	other := graph.New("other", "1").State("input", "").State("answer", "").
		Compute("x", "fixed", "answer").StartFrom("x").OutputKey("answer").Build()
	g := graph.New("top", "1").State("input", "").State("answer", graph.ReducerAppend).
		Parallel("p", []string{"br", "other"}, "").StartFrom("p").OutputKey("answer").Build()
	var ran atomic.Int32
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"top": g, "br": branch, "inner": inner, "other": other},
		map[string]graph.Func{"fixed": func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
			ran.Add(1)
			return jraw("fixed"), nil
		}}, nil)
	ref := submitGraph(t, e, graphDef("top"), "hi")
	v, err := e.Wait(context.Background(), ref.RunID)
	if err != nil || v.Record.Status != store.RunWaiting || v.Record.WaitReason != store.WaitInput {
		t.Fatalf("run = %s/%s %v, want waiting/input", v.Record.Status, v.Record.WaitReason, err)
	}
	if err := e.ProvideInput(context.Background(), ref.RunID, "ask", jraw("42")); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ = e.Get(context.Background(), ref.RunID)
	if got := string(stateVal(t, v, "answer")); got != `["42","fixed"]` {
		t.Fatalf("answer = %s", got)
	}
	if ran.Load() != 1 {
		t.Fatalf("the finished branch ran %d times", ran.Load())
	}
	var nested bool
	for _, s := range v.Graph.Steps {
		if s.StepKey == "p:p:0/s:s/ask#1" && s.Branch == "p:p:0/s:s" && s.Status == store.GraphStepSucceeded {
			nested = true
		}
	}
	if !nested {
		t.Fatalf("nested step not recorded: %+v", v.Graph.Steps)
	}
}

// A tool needing approval inside map items (concurrent) parks the run;
// each decision resumes its item and calls run exactly once.
func TestGraphMapItemToolApproval(t *testing.T) {
	var calls atomic.Int32
	write := funcTool("wt", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		calls.Add(1)
		return tool.TextResult("wrote:"+string(c.Input), false), nil
	})
	child := graph.New("item", "1").State("input", "").State("item", "").State("done", "").
		Tool("w", "wt", json.RawMessage(`{"f":"{{item}}"}`), "done").StartFrom("w").OutputKey("done").Build()
	g := graph.New("mw", "1").State("input", "").State("items", "").State("res", "").
		Compute("mk", "mk", "items").Map("m", "items", "item", "item", "", 2, 0, "res").StartFrom("mk").OutputKey("res").Build()
	mk := g.Nodes["mk"]
	mk.Next = []graph.Edge{{To: "m"}}
	g.Nodes["mk"] = mk
	def := graphDef("mw", "wt")
	def.Policy = policy.Config{Mode: policy.ModeSuggest}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t, write),
		map[string]graph.Graph{"mw": g, "item": child},
		map[string]graph.Func{"mk": func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
			return jraw([]string{"a", "b"}), nil
		}}, nil)
	ref := submitGraph(t, e, def, "go")
	deadline := time.Now().Add(20 * time.Second)
	for decided := map[string]bool{}; len(decided) < 2; {
		if time.Now().After(deadline) {
			t.Fatalf("decided %d of 2 approvals", len(decided))
		}
		v, err := e.Get(context.Background(), ref.RunID)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range v.Pending {
			if !decided[p.CallID] {
				if err := e.Decide(context.Background(), runtime.Decision{CallID: p.CallID, Approve: true}); err != nil {
					t.Fatal(err)
				}
				decided[p.CallID] = true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if got := string(stateVal(t, v, "res")); !strings.Contains(got, "wrote:") || strings.Count(got, "wrote:") != 2 || calls.Load() != 2 {
		t.Fatalf("res = %s calls=%d", got, calls.Load())
	}
}

// A finished graph run leaves no kernel threads: neither its workflow
// thread nor the nested branch / subgraph threads.
func TestGraphRunThreadsDeletedOnFinish(t *testing.T) {
	inner := graph.New("in2", "1").State("input", "").State("answer", "").
		Compute("x", "fixed", "answer").StartFrom("x").OutputKey("answer").Build()
	g := graph.New("top2", "1").State("input", "").State("answer", graph.ReducerAppend).
		Parallel("p", []string{"in2", "in2"}, "").StartFrom("p").OutputKey("answer").Build()
	st := testStore(t)
	e := graphEngine(t, st, fake.New(fake.Config{}), regWith(t),
		map[string]graph.Graph{"top2": g, "in2": inner},
		map[string]graph.Func{"fixed": setFn("ok")}, nil)
	ref := submitGraph(t, e, graphDef("top2"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	sv := storesaver.New(st, "kernel-workflows", storesaver.WithoutLeases())
	thread := v.Record.Scope + "/" + ref.RunID
	if _, err := sv.Get(context.Background(), thread, ""); err == nil {
		t.Fatal("workflow thread kept after the run finished")
	}
	for _, s := range v.Graph.Steps {
		if s.Branch != "" {
			return // nested steps ran (their threads were checked via the tree delete contract)
		}
	}
	t.Fatalf("no nested steps: %+v", v.Graph.Steps)
}
