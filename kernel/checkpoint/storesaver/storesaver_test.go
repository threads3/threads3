package storesaver_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/store"
)

var (
	ctx = context.Background()
	out = kernel.NewReducedChannel("out", kernel.Append[string])
)

func openStore(t *testing.T) store.Store {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// gate is a one-node graph whose first execution blocks until release.
type gate struct {
	started, release chan struct{}
	runs, running    atomic.Int32
	overlap          atomic.Bool
}

func newGate() *gate { return &gate{started: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) graph() *kernel.Graph {
	return kernel.New(out).
		AddNode("slow", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			if info, _ := kernel.Info(ctx); info.ThreadID != "th" {
				return kernel.Update(out.Set([]string{"x"})), nil
			}
			if g.running.Add(1) > 1 {
				g.overlap.Store(true)
			}
			defer g.running.Add(-1)
			if g.runs.Add(1) == 1 {
				close(g.started)
				<-g.release
			}
			return kernel.Update(out.Set([]string{"x"})), nil
		}).
		AddEdge(kernel.START, "slow")
}

// process compiles the graph over its own saver — like another server
// sharing the store: no in-process lock or lease state in common.
func process(t *testing.T, g *gate, st store.Store, opts ...kernel.CompileOption) *kernel.Runnable {
	t.Helper()
	r, err := g.graph().Compile(append(opts, kernel.WithCheckpointer(storesaver.New(st, "s")))...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Two processes on one store never run a thread at the same time: reject
// fails fast, enqueue waits for the holder.
func TestThreadLockAcrossProcesses(t *testing.T) {
	st := openStore(t)
	g := newGate()
	a := process(t, g, st)
	first := make(chan error, 1)
	go func() { _, err := a.Invoke(ctx, kernel.Thread("th"), kernel.Values()); first <- err }()
	<-g.started

	b := process(t, g, st, kernel.WithMultitask(kernel.MultitaskReject))
	if _, err := b.Invoke(ctx, kernel.Thread("th"), kernel.Values()); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("reject: %v, want ErrThreadBusy", err)
	}
	if _, err := b.Invoke(ctx, kernel.Thread("other"), kernel.Values()); err != nil {
		t.Fatalf("another thread: %v", err)
	}

	c := process(t, g, st)
	queued := make(chan error, 1)
	go func() { _, err := c.Invoke(ctx, kernel.Thread("th"), kernel.Values()); queued <- err }()
	select {
	case err := <-queued:
		t.Fatalf("enqueue ran while the thread was held: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(g.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-queued; err != nil {
		t.Fatal(err)
	}
	if g.overlap.Load() {
		t.Fatal("the thread ran in two processes at once")
	}
	res, err := c.GetState(ctx, kernel.Thread("th"))
	if err != nil || len(out.Get(res.State)) != 2 {
		t.Fatalf("state after both: %v %v", res, err)
	}
}

// A holder whose lease was taken over (it stalled past the ttl) cannot
// write to the thread any more.
func TestLostLeaseRefusesWrites(t *testing.T) {
	st := openStore(t)
	g := newGate()
	sv := storesaver.New(st, "s", storesaver.WithLeaseTTL(time.Hour))
	r, err := g.graph().Compile(kernel.WithCheckpointer(sv))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := r.Invoke(ctx, kernel.Thread("th"), kernel.Values()); done <- err }()
	<-g.started
	count := func() int {
		var n int
		if err := st.Transact(ctx, func(tx store.Tx) error {
			cps, err := tx.Kernel().ListCheckpoints(ctx, "s", "th", 0)
			n = len(cps)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := count()
	// another process takes the lease over as if it had expired
	if err := st.Transact(ctx, func(tx store.Tx) error {
		ok, err := tx.Kernel().Lease(ctx, "s", "th", "thief", time.Now().Add(2*time.Hour), time.Hour)
		if err == nil && !ok {
			t.Error("takeover refused")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	if err := <-done; !errors.Is(err, kernel.ErrLeaseLost) {
		t.Fatalf("invoke: %v, want ErrLeaseLost", err)
	}
	if after := count(); after != before {
		t.Fatalf("checkpoints written after the takeover: %d → %d", before, after)
	}
}

// A lease that cannot be renewed (taken over between renewals) cancels the
// holder's context with ErrLeaseLost.
func TestRenewalNoticesTakeover(t *testing.T) {
	st := openStore(t)
	sv := storesaver.New(st, "s", storesaver.WithLeaseTTL(150*time.Millisecond))
	lctx, unlock, err := sv.LockThread(ctx, "th", false)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := st.Transact(ctx, func(tx store.Tx) error {
		_, err := tx.Kernel().Lease(ctx, "s", "th", "thief", time.Now().Add(time.Hour), time.Hour)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lctx.Done():
		if !errors.Is(context.Cause(lctx), kernel.ErrLeaseLost) {
			t.Fatalf("cause = %v", context.Cause(lctx))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("takeover not noticed")
	}
}

// PutSteps stores a result record and the next checkpoint together: a
// failing OnCommit hook leaves neither.
func TestPutStepIsAtomic(t *testing.T) {
	ctx := context.Background()
	s := storesaver.New(openStore(t), "s", storesaver.WithoutLeases())
	if err := s.Put(ctx, checkpoint.Checkpoint{ThreadID: "t", ID: "c1"}); err != nil {
		t.Fatal(err)
	}
	rec := checkpoint.Record{TaskID: "1:n:0", Kind: checkpoint.KindResult, Data: json.RawMessage(`{}`)}
	fail := storesaver.Hook(func(context.Context, store.Tx) error { return errors.New("projection failed") })
	if err := s.PutSteps(ctx, []checkpoint.StepWrite{{ThreadID: "t", CheckpointID: "c1", Record: &rec, Hooks: []any{fail}, Next: &checkpoint.Checkpoint{ThreadID: "t", ID: "c2", ParentID: "c1"}}}); err == nil {
		t.Fatal("a failing hook was ignored")
	}
	if recs, _ := s.Records(ctx, "t", "c1"); len(recs) != 0 {
		t.Fatalf("record kept after a failed step: %+v", recs)
	}
	if cp, _ := s.Get(ctx, "t", ""); cp == nil || cp.ID != "c1" {
		t.Fatalf("next checkpoint kept after a failed step: %+v", cp)
	}
	if err := s.PutSteps(ctx, []checkpoint.StepWrite{{ThreadID: "t", CheckpointID: "c1", Record: &rec, Next: &checkpoint.Checkpoint{ThreadID: "t", ID: "c2", ParentID: "c1"}}}); err != nil {
		t.Fatal(err)
	}
	recs, _ := s.Records(ctx, "t", "c1")
	cp, _ := s.Get(ctx, "t", "")
	if len(recs) != 1 || cp == nil || cp.ID != "c2" {
		t.Fatalf("records %+v latest %+v", recs, cp)
	}
}

// Steps that changed nothing are held and stored with the next write, or
// when the invocation ends — an error included: the thread's history is
// complete and Continue resumes at the failed step.
func TestHeldStepsAreStored(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	var bRuns atomic.Int32
	fail := true
	g := kernel.New(out).
		AddNode("noop1", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddNode("noop2", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) {
			bRuns.Add(1)
			if fail {
				return nil, errors.New("b failed")
			}
			return kernel.Update(out.Set([]string{"b"})), nil
		}).
		AddEdge(kernel.START, "noop1").AddEdge("noop1", "noop2").AddEdge("noop2", "b")
	r, err := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "s")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil {
		t.Fatal("b's failure was lost")
	}
	// a fresh Runnable (another process) sees the held steps
	r2, _ := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "s")))
	snap, err := r2.GetState(ctx, kernel.Thread("t"))
	if err != nil || len(snap.Next) != 1 || snap.Next[0] != "b" {
		t.Fatalf("after the failure the thread should wait at b: %+v %v", snap, err)
	}
	hist, _ := r2.History(ctx, "t", 0)
	if len(hist) != 3 { // input (→ noop1), after noop1 (→ noop2), after noop2 (→ b)
		t.Fatalf("history has %d checkpoints, want 3", len(hist))
	}
	fail = false
	res, err := r2.Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil || len(out.Get(res.State)) != 1 || bRuns.Load() != 2 {
		t.Fatalf("continue: %v %+v b runs %d", err, out.Get(res.State), bRuns.Load())
	}
}
