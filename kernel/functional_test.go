package kernel_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
)

// A pause in the middle re-runs the entrypoint on Resume, but the task that
// already finished answers from the journal.
func TestEntrypointResumeDoesNotRepeatFinishedTasks(t *testing.T) {
	ctx := context.Background()
	var draws atomic.Int32
	draft := kernel.NewTask("draft", func(_ context.Context, topic string) (string, error) {
		draws.Add(1)
		return "essay about " + topic, nil
	})
	wf, err := kernel.NewEntrypoint("review", func(ctx context.Context, topic string) (string, error) {
		text, err := draft.Call(ctx, topic)
		if err != nil {
			return "", err
		}
		verdict, err := kernel.InterruptAs[string](ctx, map[string]string{"review": text})
		if err != nil {
			return "", err
		}
		return text + " (" + verdict + ")", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := kernel.Thread("t")
	_, pending, err := wf.Invoke(ctx, cfg, "cats")
	if err != nil || len(pending) != 1 {
		t.Fatalf("first run: %v %v", err, pending)
	}
	out, pending, err := wf.Resume(ctx, cfg, "approved")
	if err != nil || len(pending) != 0 {
		t.Fatalf("resume: %v %v", err, pending)
	}
	if out != "essay about cats (approved)" || draws.Load() != 1 {
		t.Fatalf("out %q, draft ran %d times", out, draws.Load())
	}
}

// A run that fails after a task finished continues without repeating it.
func TestEntrypointContinueAfterAFailure(t *testing.T) {
	ctx := context.Background()
	var charges atomic.Int32
	var flaky atomic.Bool
	flaky.Store(true)
	charge := kernel.NewTask("charge", func(_ context.Context, amount int) (string, error) {
		charges.Add(1)
		return fmt.Sprintf("charged %d", amount), nil
	})
	notify := kernel.NewTask("notify", func(_ context.Context, msg string) (bool, error) {
		if flaky.Load() {
			return false, errors.New("mail server down")
		}
		return true, nil
	})
	sv := checkpoint.NewMemory()
	wf, _ := kernel.NewEntrypoint("order", func(ctx context.Context, amount int) (string, error) {
		receipt, err := charge.Call(ctx, amount)
		if err != nil {
			return "", err
		}
		if _, err := notify.Call(ctx, receipt); err != nil {
			return "", err
		}
		return receipt, nil
	}, kernel.WithCheckpointer(sv))
	cfg := kernel.Thread("o-1")
	if _, _, err := wf.Invoke(ctx, cfg, 42); err == nil {
		t.Fatal("expected the notify failure")
	}
	flaky.Store(false)
	// a new process over the same saver
	again, _ := kernel.NewEntrypoint("order", func(ctx context.Context, amount int) (string, error) {
		receipt, err := charge.Call(ctx, amount)
		if err != nil {
			return "", err
		}
		if _, err := notify.Call(ctx, receipt); err != nil {
			return "", err
		}
		return receipt, nil
	}, kernel.WithCheckpointer(sv))
	out, _, err := again.Continue(ctx, cfg)
	if err != nil || out != "charged 42" || charges.Load() != 1 {
		t.Fatalf("continue: %q %v, charged %d times", out, err, charges.Load())
	}
}

// Futures run concurrently and keep their results across a re-run.
func TestEntrypointParallelTasks(t *testing.T) {
	ctx := context.Background()
	var runs atomic.Int32
	square := kernel.NewTask("square", func(_ context.Context, n int) (int, error) {
		runs.Add(1)
		return n * n, nil
	})
	wf, _ := kernel.NewEntrypoint("sum", func(ctx context.Context, ns []int) (int, error) {
		var fs []*kernel.Future[int]
		for _, n := range ns {
			fs = append(fs, square.Go(ctx, n))
		}
		total := 0
		for _, f := range fs {
			v, err := f.Wait()
			if err != nil {
				return 0, err
			}
			total += v
		}
		if _, err := kernel.Interrupt(ctx, "confirm"); err != nil {
			return 0, err
		}
		return total, nil
	})
	cfg := kernel.Thread("s")
	if _, pending, err := wf.Invoke(ctx, cfg, []int{1, 2, 3, 4}); err != nil || len(pending) != 1 {
		t.Fatalf("first: %v %v", err, pending)
	}
	total, _, err := wf.Resume(ctx, cfg, true)
	if err != nil || total != 30 || runs.Load() != 4 {
		t.Fatalf("total %d err %v runs %d", total, err, runs.Load())
	}
}

// Previous is the thread's last return value.
func TestEntrypointPrevious(t *testing.T) {
	ctx := context.Background()
	wf, _ := kernel.NewEntrypoint("counter", func(ctx context.Context, step int) (int, error) {
		prev, _ := kernel.Previous[int](ctx)
		return prev + step, nil
	})
	cfg := kernel.Thread("c")
	for i, want := range []int{1, 3, 6} {
		got, _, err := wf.Invoke(ctx, cfg, i+1)
		if err != nil || got != want {
			t.Fatalf("run %d: %d %v", i, got, err)
		}
	}
	if snaps, err := wf.Runnable().History(ctx, "c", 0); err != nil || len(snaps) == 0 {
		t.Fatalf("history: %v %d", err, len(snaps))
	}
}

// Outside an entrypoint a task is a plain call.
func TestTaskOutsideAnEntrypoint(t *testing.T) {
	double := kernel.NewTask("double", func(_ context.Context, n int) (int, error) { return 2 * n, nil })
	if v, err := double.Call(context.Background(), 21); err != nil || v != 42 {
		t.Fatalf("%d %v", v, err)
	}
}
