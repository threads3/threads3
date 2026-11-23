package kernel_test

import (
	"context"
	"testing"
	"time"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
)

func TestDurableSleepAndWaitEventWithScheduler(t *testing.T) {
	ctx := context.Background()
	status := kernel.NewChannel[string]("status")
	webhook := kernel.NewChannel[string]("webhook")

	t0 := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	wakeAt := t0.Add(30 * time.Minute)

	type deployEvent struct {
		Status string `json:"status"`
	}
	g := kernel.New(status, webhook).
		AddNode("wait_then_check", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			if err := kernel.SleepUntil(ctx, "cooldown", wakeAt); err != nil {
				return nil, err
			}
			ev, err := kernel.WaitEventAs[deployEvent](ctx, "deploy-cb", "deploy.finished")
			if err != nil {
				return nil, err
			}
			return kernel.Update(status.Set("done"), webhook.Set(ev.Status)), nil
		}).
		AddEdge(kernel.START, "wait_then_check")

	saver := checkpoint.NewMemory()
	r, err := g.Compile(kernel.WithCheckpointer(saver))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Initial run pauses at SleepUntil.
	res, err := r.Invoke(ctx, kernel.Thread("wf-1"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	waits := kernel.PendingWaits(res.Interrupts)
	if len(waits) != 1 || waits[0].Kind != kernel.WaitKindSleep || !waits[0].WakeAt.Equal(wakeAt) {
		t.Fatalf("expected sleep wait: %+v", waits)
	}

	// 2. Before wakeAt, Scheduler.PollOnce does not wake the thread.
	now := t0.Add(10 * time.Minute)
	sched := kernel.NewScheduler(r).WithClock(func() time.Time { return now })
	woken, err := sched.PollOnce(ctx)
	if err != nil || woken != 0 {
		t.Fatalf("early poll: woken=%d err=%v", woken, err)
	}

	// 3. After wakeAt, Scheduler wakes the sleep and advances to WaitEvent.
	now = wakeAt.Add(time.Second)
	woken, err = sched.PollOnce(ctx)
	if err != nil || woken != 1 {
		t.Fatalf("due poll: woken=%d err=%v", woken, err)
	}
	snap, err := r.GetState(ctx, kernel.Thread("wf-1"))
	if err != nil {
		t.Fatal(err)
	}
	waits = kernel.PendingWaits(snap.Interrupts)
	if len(waits) != 1 || waits[0].Kind != kernel.WaitKindEvent || waits[0].Topic != "deploy.finished" {
		t.Fatalf("expected event wait after sleep woke: %+v", waits)
	}

	// 4. Delivering an unrelated topic does nothing; matching topic completes the workflow.
	if _, delivered, err := sched.Deliver(ctx, "wf-1", "other.topic", deployEvent{Status: "x"}); err != nil || delivered {
		t.Fatalf("wrong topic delivered: %v %v", delivered, err)
	}
	final, delivered, err := sched.Deliver(ctx, "wf-1", "deploy.finished", deployEvent{Status: "healthy"})
	if err != nil || !delivered || status.Get(final.State) != "done" || webhook.Get(final.State) != "healthy" {
		t.Fatalf("deliver: delivered=%v err=%v status=%q webhook=%q", delivered, err, status.Get(final.State), webhook.Get(final.State))
	}
}
