package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// WaitKind classifies durable wait interrupts (Sleep / WaitEvent).
type WaitKind string

const (
	WaitKindSleep WaitKind = "sleep"
	WaitKindEvent WaitKind = "event"
)

// WaitPayload is the JSON payload stored on a durable Sleep or WaitEvent
// interrupt so external schedulers and webhook handlers can inspect and
// wake paused threads without knowing graph internals.
type WaitPayload struct {
	Kind   WaitKind  `json:"threads3_wait"`
	Key    string    `json:"key"`
	WakeAt time.Time `json:"wake_at,omitempty"`
	Topic  string    `json:"topic,omitempty"`
}

// PendingWait describes a durable timer or event pause extracted from a
// thread's pending interrupts.
type PendingWait struct {
	InterruptID string
	Node        string
	TaskID      string
	Kind        WaitKind
	Key         string
	WakeAt      time.Time
	Topic       string
}

// Sleep durably pauses the current node for d (releasing all goroutines
// and memory until resumed). key uniquely identifies the sleep within the
// node so re-runs skip already-completed sleeps.
func Sleep(ctx context.Context, key string, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	return SleepUntil(ctx, key, time.Now().UTC().Add(d))
}

// SleepUntil durably pauses the current node until wakeAt (UTC).
func SleepUntil(ctx context.Context, key string, wakeAt time.Time) error {
	payload := WaitPayload{
		Kind:   WaitKindSleep,
		Key:    key,
		WakeAt: wakeAt.UTC(),
	}
	_, err := InterruptFor(ctx, "sleep:"+key, payload)
	return err
}

// WaitEvent durably pauses the current node until an external event on
// topic is delivered (via DeliverEvent or Scheduler.Deliver) and returns
// the raw JSON payload.
func WaitEvent(ctx context.Context, key, topic string) (json.RawMessage, error) {
	payload := WaitPayload{
		Kind:  WaitKindEvent,
		Key:   key,
		Topic: topic,
	}
	return InterruptFor(ctx, "event:"+key, payload)
}

// WaitEventAs is WaitEvent decoding the delivered payload into T.
func WaitEventAs[T any](ctx context.Context, key, topic string) (T, error) {
	var zero T
	raw, err := WaitEvent(ctx, key, topic)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return zero, fmt.Errorf("kernel: decode event %q: %w", topic, err)
	}
	return out, nil
}

// PendingWaits extracts durable Sleep and WaitEvent pauses from interrupts.
func PendingWaits(interrupts []PendingInterrupt) []PendingWait {
	var out []PendingWait
	for _, it := range interrupts {
		var p WaitPayload
		if json.Unmarshal(it.Value, &p) != nil || (p.Kind != WaitKindSleep && p.Kind != WaitKindEvent) {
			continue
		}
		out = append(out, PendingWait{
			InterruptID: it.ID,
			Node:        it.Node,
			TaskID:      it.TaskID,
			Kind:        p.Kind,
			Key:         p.Key,
			WakeAt:      p.WakeAt,
			Topic:       p.Topic,
		})
	}
	return out
}

// WakeSleep builds the Input that resumes a due Sleep interrupt.
func WakeSleep(interruptID string) *Input {
	return ResumeEach(map[string]any{interruptID: map[string]any{"woke": true}})
}

// DeliverEvent builds the Input that delivers payload to a WaitEvent interrupt.
func DeliverEvent(interruptID string, payload any) *Input {
	return ResumeEach(map[string]any{interruptID: payload})
}

// Scheduler polls a Runnable's checkpointer for due Sleep timers and
// delivers external WaitEvent signals to paused threads.
type Scheduler struct {
	r   *Runnable
	now func() time.Time
}

// NewScheduler creates a Scheduler bound to r.
func NewScheduler(r *Runnable) *Scheduler {
	return &Scheduler{r: r, now: func() time.Time { return time.Now().UTC() }}
}

// WithClock overrides the scheduler's clock (useful in tests).
func (s *Scheduler) WithClock(fn func() time.Time) *Scheduler {
	if fn != nil {
		s.now = fn
	}
	return s
}

// PollOnce scans threads (requires a saver implementing checkpoint.ThreadLister)
// and resumes every thread whose Sleep interrupt has WakeAt <= now.
func (s *Scheduler) PollOnce(ctx context.Context) (woken int, err error) {
	tl, ok := s.r.Saver().(checkpoint.ThreadLister)
	if !ok {
		return 0, fmt.Errorf("kernel.Scheduler: saver does not implement checkpoint.ThreadLister")
	}
	ids, err := tl.Threads(ctx, 0)
	if err != nil {
		return 0, err
	}
	now := s.now()
	for _, tid := range ids {
		snap, serr := s.r.GetState(ctx, Thread(tid))
		if serr != nil || len(snap.Interrupts) == 0 {
			continue
		}
		due := map[string]any{}
		for _, w := range PendingWaits(snap.Interrupts) {
			if w.Kind == WaitKindSleep && !w.WakeAt.After(now) {
				due[w.InterruptID] = map[string]any{"woke_at": now}
			}
		}
		if len(due) == 0 {
			continue
		}
		if _, rerr := s.r.Invoke(ctx, Thread(tid), ResumeEach(due)); rerr != nil {
			return woken, rerr
		}
		woken++
	}
	return woken, nil
}

// Deliver finds a pending WaitEvent matching topic on threadID and resumes
// the thread with payload. Returns (res, true, nil) when delivered, or
// (nil, false, nil) if the thread is not waiting on topic.
func (s *Scheduler) Deliver(ctx context.Context, threadID, topic string, payload any) (*Result, bool, error) {
	snap, err := s.r.GetState(ctx, Thread(threadID))
	if err != nil {
		return nil, false, err
	}
	answers := map[string]any{}
	for _, w := range PendingWaits(snap.Interrupts) {
		if w.Kind == WaitKindEvent && w.Topic == topic {
			answers[w.InterruptID] = payload
		}
	}
	if len(answers) == 0 {
		return nil, false, nil
	}
	res, err := s.r.Invoke(ctx, Thread(threadID), ResumeEach(answers))
	return res, true, err
}

// Run polls at interval until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if _, err := s.PollOnce(ctx); err != nil && ctx.Err() == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
