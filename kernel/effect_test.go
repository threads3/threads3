package kernel_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
)

// effectGraph sends one mail per run, guarded by BeginEffect.
func effectGraph(t *testing.T, path string, sent *atomic.Int32, fail *atomic.Bool) *kernel.Runnable {
	s, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return must(t, kernel.New(log).
		AddNode("mail", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			rc, err := kernel.BeginEffect(ctx, map[string]string{"to": "team"})
			if err != nil {
				return nil, err
			}
			if rc.Applied {
				return kernel.Update(log.Set([]string{"confirmed: " + rc.Note})), nil
			}
			if fail.Load() {
				return nil, errors.New("smtp refused") // known failure: closes the mark
			}
			sent.Add(1)
			return kernel.Update(log.Set([]string{"sent"})), nil
		}).
		AddEdge(kernel.START, "mail"), kernel.WithCheckpointer(s))
}

func TestBeginEffectUnknownOutcomeNeedsVerdict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	var sent atomic.Int32
	var fail atomic.Bool

	// A known failure after BeginEffect re-runs normally.
	fail.Store(true)
	r := effectGraph(t, path, &sent, &fail)
	if _, err := r.Invoke(ctx, kernel.Thread("known"), kernel.Values()); err == nil {
		t.Fatal("expected the failure")
	}
	fail.Store(false)
	if res, err := r.Invoke(ctx, kernel.Thread("known"), nil); err != nil || res.Interrupted() || sent.Load() != 1 {
		t.Fatalf("known failure should re-run: %+v %v sent=%d", res, err, sent.Load())
	}

	// Dying inside the effect: a "crash" that leaves no outcome. We
	// simulate it by cancelling the run from inside the node.
	sent.Store(0)
	r = effectGraph(t, path, &sent, &fail)
	cctx, cancel := context.WithCancel(ctx)
	g := kernel.New(log).AddNode("mail", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
		if _, err := kernel.BeginEffect(ctx, "mail"); err != nil {
			return nil, err
		}
		sent.Add(1)
		cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}).AddEdge(kernel.START, "mail")
	s, _ := sqlite.Open(path)
	defer s.Close()
	crashing := must(t, g, kernel.WithCheckpointer(s))
	crashing.Invoke(cctx, kernel.Thread("t"), kernel.Values())
	if sent.Load() != 1 {
		t.Fatalf("sent = %d", sent.Load())
	}

	// A new process on the same file: the task is NOT re-run.
	res, err := r.Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil || len(res.Interrupts) != 1 || !res.Interrupts[0].Unknown || sent.Load() != 1 {
		t.Fatalf("recovery: %+v %v sent=%d", res.Interrupts, err, sent.Load())
	}
	// Verdict "applied": the node reports the outcome without sending again.
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume(kernel.Reconcile{Applied: true, Note: "seen in the outbox"}))
	if err != nil || res.Interrupted() || sent.Load() != 1 {
		t.Fatalf("applied: %+v %v sent=%d", res, err, sent.Load())
	}
	if got := log.Get(res.State); len(got) != 1 || got[0] != "confirmed: seen in the outbox" {
		t.Fatalf("log = %v", got)
	}

	// Verdict "rerun" on another crashed thread runs the effect again.
	cctx, cancel = context.WithCancel(ctx)
	defer cancel()
	crashing.Invoke(cctx, kernel.Thread("u"), kernel.Values())
	res, _ = r.Invoke(ctx, kernel.Thread("u"), nil)
	if !res.Interrupted() {
		t.Fatal("expected an unknown-outcome pause")
	}
	if _, err := r.Invoke(ctx, kernel.Thread("u"), kernel.Resume("not a verdict")); err == nil {
		t.Fatal("a non-Reconcile resume was accepted")
	}
	res, err = r.Invoke(ctx, kernel.Thread("u"), kernel.Resume(kernel.Reconcile{Applied: false}))
	if err != nil || res.Interrupted() || sent.Load() != 3 {
		t.Fatalf("rerun: %v sent=%d", err, sent.Load())
	}
}
