package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// The kernel turn loop runs a tool-calling run to the same end state, and
// it is really the kernel graph doing it.
func TestKernelLoopDrivesRuns(t *testing.T) {
	st := testStore(t)
	ran := 0
	reg := regWith(t, funcTool("look", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		ran++
		return tool.TextResult("seen", false), nil
	}))
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "look", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m}, Tools: reg, Workdir: t.TempDir(), Retry: fastRetry(), KernelLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("look"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if rec.Result != "done" || ran != 1 {
		t.Fatalf("result=%q ran=%d", rec.Result, ran)
	}
	if e.KernelLoopSteps() < 3 { // boundary → exec → boundary → model → boundary...
		t.Fatalf("kernel loop steps = %d", e.KernelLoopSteps())
	}
	if os.Getenv("THREADS3_KERNEL_LOOP") == "" {
		legacy := newEngine(t, testStore(t), fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("x")}}}), regWith(t))
		ref, _ := legacy.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("go")})
		mustTerminal(t, legacy, ref.RunID, store.RunSucceeded)
		if legacy.KernelLoopSteps() != 0 {
			t.Fatal("the legacy loop used the kernel")
		}
	}
}

// Workflow (graph) runs go through the kernel graph loop too.
func TestKernelLoopDrivesGraphRuns(t *testing.T) {
	if os.Getenv("THREADS3_KERNEL_WORKFLOWS") == "1" {
		t.Skip("graph runs use the kernel workflow driver, not the wrapped loop")
	}
	g := graph.New("seq2", "1").State("input", "").State("a", "").State("b", "").
		Compute("n1", "one", "a", graph.Edge{To: "n2"}).
		Compute("n2", "two", "b").
		StartFrom("n1").OutputKey("b").Build()
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"seq2": g},
		Funcs:  map[string]graph.Func{"one": setFn("1"), "two": setFn("2")}, KernelLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref := submitGraph(t, e, graphDef("seq2"), "hi")
	if rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded); rec.Result != "2" {
		t.Fatalf("result = %q", rec.Result)
	}
	if e.KernelGraphSteps() < 3 {
		t.Fatalf("graph kernel steps = %d", e.KernelGraphSteps())
	}
}

// With KernelWorkflows a graph run executes as a kernel workflow whose
// thread is checkpointed in the engine store, and the engine's records
// (steps, state, result) are written as before.
func TestKernelWorkflowsDriveGraphRuns(t *testing.T) {
	g := graph.New("wf", "1").State("input", "").State("a", "").State("b", "").
		Compute("n1", "one", "a", graph.Edge{To: "n2"}).
		Compute("n2", "two", "b").
		StartFrom("n1").OutputKey("b").Build()
	st := testStore(t)
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Graphs: map[string]graph.Graph{"wf": g},
		Funcs:  map[string]graph.Func{"one": setFn("1"), "two": setFn("2")}, KernelWorkflows: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref := submitGraph(t, e, graphDef("wf"), "hi")
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if rec.Result != "2" {
		t.Fatalf("result = %q", rec.Result)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Graph.Steps) != 2 || v.Graph.Steps[0].StepKey != "n1#1" || string(v.Graph.State["a"]) != `"1"` || len(v.Graph.Steps[1].State) == 0 {
		t.Fatalf("engine records: steps=%+v state=%v", v.Graph.Steps, v.Graph.State)
	}
	var n int
	st.Transact(context.Background(), func(tx store.Tx) error {
		cps, err := tx.Kernel().ListCheckpoints(context.Background(), "kernel-workflows", rec.Scope+"/"+ref.RunID, 0)
		n = len(cps)
		return err
	})
	if n < 3 {
		t.Fatalf("kernel checkpoints in the store = %d", n)
	}
}
