package kernel_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/kernel"
)

// fanOut sends n parallel "work" tasks that run body.
func fanOut(n int, body kernel.Node) *kernel.Graph {
	return kernel.New(log).
		AddNode("work", body).
		AddSendEdges(kernel.START, func(kernel.State) []kernel.Send {
			out := make([]kernel.Send, n)
			for i := range out {
				out[i] = kernel.Send{Node: "work"}
			}
			return out
		})
}

func TestMaxConcurrencyBoundsParallelTasks(t *testing.T) {
	var running, peak atomic.Int32
	g := fanOut(12, func(context.Context, kernel.State) (*kernel.Command, error) {
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(5 * time.Millisecond)
		running.Add(-1)
		return kernel.Update(log.Set([]string{"x"})), nil
	})
	r := must(t, g, kernel.WithMaxConcurrency(3))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || len(log.Get(res.State)) != 12 {
		t.Fatalf("%v %d", err, len(log.Get(res.State)))
	}
	if p := peak.Load(); p > 3 || p < 2 {
		t.Fatalf("peak concurrency = %d, want ≤ 3 (and actually parallel)", p)
	}
}

func TestFirstFailureCancelsSiblings(t *testing.T) {
	var cancelled atomic.Int32
	var calls atomic.Int32
	g := fanOut(4, func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
		info, _ := kernel.Info(ctx)
		if calls.Add(1) == 1 || info.TaskID == "0:work:0" {
			return nil, fmt.Errorf("boom in %s", info.TaskID)
		}
		select {
		case <-ctx.Done():
			cancelled.Add(1)
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return kernel.Update(), nil
		}
	})
	start := time.Now()
	_, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	var nerr *kernel.NodeError
	if !errors.As(err, &nerr) || errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v (want the first failure, not a sibling's cancellation)", err)
	}
	if time.Since(start) > 2*time.Second || cancelled.Load() == 0 {
		t.Fatalf("siblings not cancelled: %d cancelled after %v", cancelled.Load(), time.Since(start))
	}
}

func TestEventsBreakCancelsRunningTasks(t *testing.T) {
	started := make(chan struct{})
	var sawCancel atomic.Bool
	g := kernel.New(log).
		AddNode("fast", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"fast"})), nil
		}).
		AddNode("slow", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			close(started)
			select {
			case <-ctx.Done():
				sawCancel.Store(true)
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return kernel.Update(log.Set([]string{"slow"})), nil
			}
		}).
		AddEdge(kernel.START, "fast").AddEdge(kernel.START, "slow")
	r := must(t, g)
	for ev := range r.Events(ctx, kernel.Thread("t"), kernel.Values()) {
		if ev.Kind == kernel.EventUpdates && ev.Node == "fast" {
			<-started
			break
		}
	}
	if !sawCancel.Load() {
		t.Fatal("breaking out did not cancel the running task")
	}
	snap, _ := r.GetState(ctx, kernel.Thread("t"))
	if len(snap.Next) != 2 {
		t.Fatalf("step should stay pending: %v", snap.Next)
	}
}

// MultitaskReject refuses an Invoke on a thread that is running; the
// default (enqueue) waits for it.
func TestMultitaskRejectsBusyThread(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var runs atomic.Int32
	g := kernel.New(log).
		AddNode("slow", func(context.Context, kernel.State) (*kernel.Command, error) {
			if runs.Add(1) == 1 {
				close(started)
				<-release
			}
			return kernel.Update(log.Set([]string{"x"})), nil
		}).
		AddEdge(kernel.START, "slow")
	reject := must(t, g, kernel.WithMultitask(kernel.MultitaskReject))
	done := make(chan error, 1)
	go func() { _, err := reject.Invoke(ctx, kernel.Thread("t"), kernel.Values()); done <- err }()
	<-started
	if _, err := reject.Invoke(ctx, kernel.Thread("t"), kernel.Values()); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("second invoke: %v, want ErrThreadBusy", err)
	}
	if _, err := reject.Invoke(ctx, kernel.Thread("other"), kernel.Values()); err != nil {
		t.Fatalf("another thread: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := reject.Invoke(ctx, kernel.Thread("t"), kernel.Values()); err != nil {
		t.Fatalf("after the first finished: %v", err)
	}
}
