package runtime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Two engines share one store (design 20 F1): a run executing on a live
// engine is never taken by the other; when its engine goes away, the other
// recovers and finishes it.
func TestMultiInstanceRecoversRunsOfGoneEngine(t *testing.T) {
	st := testStore(t)
	if _, ok := st.(store.Liveness); !ok {
		t.Skip("store without liveness (multi-instance needs PostgreSQL)")
	}
	release := make(chan struct{})
	var started, ran atomic.Int32
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started.Add(1)
		select {
		case <-release:
			ran.Add(1)
			return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}, nil
		case <-ctx.Done():
			return tool.Result{}, ctx.Err()
		}
	})
	open := func(m model.Model) *runtime.Engine {
		e, err := runtime.New(context.Background(), runtime.Config{
			Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": m},
			Tools: regWith(t, block), Workdir: t.TempDir(), Retry: fastRetry(),
			MultiInstance: true, LeaseTTL: 2 * time.Second, // generous: heartbeats run late under -race load
		})
		if err != nil {
			t.Fatalf("runtime.New: %v", err)
		}
		t.Cleanup(func() { e.Close() })
		return e
	}
	a := open(fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "block", []byte(`{}`))}}}))
	ref, err := a.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("block"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "engine a runs the tool", func() bool { return started.Load() == 1 })

	b := open(fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("finished-by-b")}}}))
	// well past the lease: a is alive and heartbeating, b must not take the run
	time.Sleep(4 * time.Second)
	if v, _ := b.Get(context.Background(), ref.RunID); v.Record.Status != store.RunRunning || started.Load() != 1 {
		t.Fatalf("a live engine's run was taken: status %s, started %d", v.Record.Status, started.Load())
	}

	a.Close() // a goes away mid-run
	close(release)
	rec := mustTerminal(t, b, ref.RunID, store.RunSucceeded)
	if rec.Result != "finished-by-b" {
		t.Fatalf("result %q", rec.Result)
	}
	if started.Load() < 2 {
		t.Fatalf("b did not re-run the read-only call: started %d", started.Load())
	}
}

// F2: a watcher on engine b receives the events of a run executing on a,
// and a cancel sent through b aborts a's in-flight tool.
func TestMultiInstanceWatchAndCancelAcrossEngines(t *testing.T) {
	st := testStore(t)
	if _, ok := st.(store.Liveness); !ok {
		t.Skip("store without liveness (multi-instance needs PostgreSQL)")
	}
	var aborted atomic.Int32
	started := make(chan struct{}, 1)
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		aborted.Add(1)
		return tool.Result{}, ctx.Err()
	})
	open := func(m model.Model) *runtime.Engine {
		e, err := runtime.New(context.Background(), runtime.Config{
			Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": m},
			Tools: regWith(t, block), Workdir: t.TempDir(), Retry: fastRetry(),
			MultiInstance: true, LeaseTTL: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("runtime.New: %v", err)
		}
		t.Cleanup(func() { e.Close() })
		return e
	}
	a := open(fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "block", []byte(`{}`))}}}))
	b := open(fake.New(fake.Config{}))
	ref, err := a.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("block"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ch, err := b.Watch(ctx, ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Cancel(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	finished := false
	for ev := range ch {
		if ev.Type == schema.EventRunFinished {
			finished = true
			break
		}
	}
	if !finished {
		t.Fatal("watcher on b never saw run.finished")
	}
	v, _ := b.Get(ctx, ref.RunID)
	if v.Record.Status != store.RunCancelled {
		t.Fatalf("status %s", v.Record.Status)
	}
	waitFor(t, "a aborts the in-flight tool", func() bool { return aborted.Load() == 1 })
}

// LISTEN/NOTIFY (design 20): with the poll slowed to a minute, another
// engine's events and a cancel still arrive at once.
func TestMultiInstanceNotificationsAreNearRealTime(t *testing.T) {
	st := testStore(t)
	if _, ok := st.(store.Notifier); !ok {
		t.Skip("store without change notifications (PostgreSQL only)")
	}
	defer runtime.SetCrossPoll(time.Minute, time.Minute)()
	var aborted atomic.Int32
	started := make(chan struct{}, 1)
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		aborted.Add(1)
		return tool.Result{}, ctx.Err()
	})
	open := func(m model.Model) *runtime.Engine {
		e, err := runtime.New(context.Background(), runtime.Config{
			Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": m},
			Tools: regWith(t, block), Workdir: t.TempDir(), Retry: fastRetry(),
			MultiInstance: true, LeaseTTL: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("runtime.New: %v", err)
		}
		t.Cleanup(func() { e.Close() })
		return e
	}
	a := open(fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "block", []byte(`{}`))}}}))
	b := open(fake.New(fake.Config{}))
	time.Sleep(300 * time.Millisecond) // both listeners up
	ref, err := a.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("block"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ch, err := b.Watch(ctx, ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	if err := b.Cancel(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	for ev := range ch {
		if ev.Type == schema.EventRunFinished {
			break
		}
	}
	if d := time.Since(t0); d > 5*time.Second || aborted.Load() != 1 {
		t.Fatalf("cancel across engines took %s (aborted=%d); notifications not used", d, aborted.Load())
	}
}
