package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"sync/atomic"
	"testing"
	"time"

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
	skipOnAgentkitLoop(t)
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
		Models: map[string]model.Model{"fake": m}, Tools: reg, Workdir: t.TempDir(), Retry: fastRetry()})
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

}

// loopThreads counts the turn-loop threads kept in the store for a run.
func loopThreads(t *testing.T, st store.Store, scope, runID string) int {
	t.Helper()
	var n int
	if err := st.Transact(context.Background(), func(tx store.Tx) error {
		cps, err := tx.Kernel().ListCheckpoints(context.Background(), "kernel-loop", scope+"/"+runID, 0)
		n = len(cps)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// closeBeforeCommit opens an engine whose first commit waits for the
// engine to close, submits a run and closes the engine there: the model
// reply is recorded, the decision is not.
func closeBeforeCommit(t *testing.T, st store.Store, m model.Model) (runtime.Config, runtime.RunRef) {
	t.Helper()
	cfg := runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": m},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry()}
	var once atomic.Bool
	at := make(chan struct{})
	cfg.SetBeforeCommit(func(ctx context.Context, _ string) {
		if once.CompareAndSwap(false, true) {
			close(at)
			<-ctx.Done()
		}
	})
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-at:
	case <-time.After(10 * time.Second):
		t.Fatal("commit never reached")
	}
	e1.Close()
	return cfg, ref
}

// A worker that stops between the model call and its commit leaves the
// reply in the store; the next worker commits it without a second call.
func TestKernelLoopResumesRecordedReply(t *testing.T) {
	skipOnAgentkitLoop(t)
	st := testStore(t)
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("first")}, {Message: textMsg("second")}}})
	cfg, ref := closeBeforeCommit(t, st, m)
	if n := loopThreads(t, st, "local", ref.RunID); n != 1 {
		t.Fatalf("stored turn-loop checkpoints after close = %d, want 1", n)
	}
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	rec := mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	if rec.Result != "first" || len(m.Requests()) != 1 {
		t.Fatalf("result=%q model calls=%d", rec.Result, len(m.Requests()))
	}
	if n := loopThreads(t, st, rec.Scope, ref.RunID); n != 0 {
		t.Fatalf("stored turn-loop checkpoints after the run = %d", n)
	}
}

// A recorded reply answers the context it was produced from: input that
// arrived since (a steer) discards it and the turn is asked again.
func TestKernelLoopDiscardsStaleReply(t *testing.T) {
	skipOnAgentkitLoop(t)
	st := testStore(t)
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("first")}, {Message: textMsg("second")}}})
	cfg, ref := closeBeforeCommit(t, st, m)
	var e2 *runtime.Engine
	var steered atomic.Bool
	cfg.SetBeforeCommit(func(ctx context.Context, runID string) {
		if steered.CompareAndSwap(false, true) {
			if err := e2.Steer(ctx, runtime.SteerInput{RunID: runID, Content: runtime.TextInput("also this")}); err != nil {
				t.Errorf("steer: %v", err)
			}
		}
	})
	var err error
	if e2, err = runtime.New(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	rec := mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	if rec.Result != "second" || len(m.Requests()) != 2 {
		t.Fatalf("result=%q model calls=%d", rec.Result, len(m.Requests()))
	}
	v, _ := e2.Get(context.Background(), ref.RunID)
	for _, msg := range viewMessages(v) {
		for _, b := range msg.Content {
			if b.Text == "first" {
				t.Fatal("the stale reply was committed")
			}
		}
	}
}

// A graph run executes as a kernel workflow whose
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
		Funcs:  map[string]graph.Func{"one": setFn("1"), "two": setFn("2")}})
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

// skipOnAgentkitLoop skips tests of the legacy kernel turn loop's
// internals unless the suite runs on it (THREADS3_TEST_LEGACY_LOOP=1).
func skipOnAgentkitLoop(t *testing.T) {
	if os.Getenv("THREADS3_TEST_LEGACY_LOOP") != "1" {
		t.Skip("legacy kernel turn loop internals")
	}
}
