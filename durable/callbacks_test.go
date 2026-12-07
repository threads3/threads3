package durable_test

import (
	"context"
	"sync"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
)

type callbackRecorder struct {
	mu     sync.Mutex
	events []durable.RunInfo
}

func (h *callbackRecorder) OnStart(ctx context.Context, info durable.RunInfo, input any) context.Context {
	h.mu.Lock()
	h.events = append(h.events, info)
	h.mu.Unlock()
	return ctx
}
func (h *callbackRecorder) OnEnd(context.Context, durable.RunInfo, any)     {}
func (h *callbackRecorder) OnError(context.Context, durable.RunInfo, error) {}
func (h *callbackRecorder) OnStream(context.Context, durable.RunInfo, any)  {}

func TestDurableCallbacksFireOnlyForExecutedSteps(t *testing.T) {
	st := log.NewMemory()
	h := &callbackRecorder{}
	run := func() {
		_, err := durable.Run(context.Background(), st, "cb", func(c durable.Ctx) (string, error) {
			return durable.Step(c, "work", func(context.Context) (string, error) { return "done", nil })
		}, durable.WithCallbacks(h))
		if err != nil {
			t.Fatal(err)
		}
	}
	run()
	run()
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, e := range h.events {
		if e.Kind == durable.KindStep {
			count++
			if e.Thread != "cb" || e.StepKey == "" {
				t.Fatalf("info %+v", e)
			}
		}
	}
	if count != 1 {
		t.Fatalf("step callbacks %d events %+v", count, h.events)
	}
}

func TestDurableCallbacksPropagateToChildThread(t *testing.T) {
	st := log.NewMemory()
	h := &callbackRecorder{}
	_, err := durable.Run(context.Background(), st, "parent", func(c durable.Ctx) (string, error) {
		return durable.Child(c, "child", "child-thread", func(cc durable.Ctx) (string, error) {
			return durable.Step(cc, "work", func(context.Context) (string, error) { return "done", nil })
		})
	}, durable.WithCallbacks(h))
	if err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, e := range h.events {
		if e.Kind == durable.KindStep && e.Name != "input" && e.Thread != "child-thread" {
			t.Fatalf("child step used parent thread %+v", e)
		}
	}
}

type wrappingCallback struct{}

type callbackTestKey struct{}

func (wrappingCallback) OnStart(ctx context.Context, info durable.RunInfo, input any) context.Context {
	return context.WithValue(ctx, callbackTestKey{}, true)
}
func (wrappingCallback) OnEnd(context.Context, durable.RunInfo, any)     {}
func (wrappingCallback) OnError(context.Context, durable.RunInfo, error) {}
func (wrappingCallback) OnStream(context.Context, durable.RunInfo, any)  {}

func TestCallbackWrappedStepContextRemainsDurable(t *testing.T) {
	st := log.NewMemory()
	_, err := durable.Run(context.Background(), st, "cb-wrap", func(c durable.Ctx) (string, error) {
		return durable.Step(c, "work", func(ctx context.Context) (string, error) {
			if _, ok := ctx.(durable.Ctx); !ok {
				t.Fatalf("step context %T", ctx)
			}
			if ctx.Value(callbackTestKey{}) != true {
				t.Fatal("callback context value missing")
			}
			return "done", nil
		})
	}, durable.WithCallbacks(wrappingCallback{}))
	if err != nil {
		t.Fatal(err)
	}
}

type pauseCallbackRecorder struct {
	starts int
	errors int
}

func (h *pauseCallbackRecorder) OnStart(ctx context.Context, info durable.RunInfo, input any) context.Context {
	if info.Kind == durable.KindStep {
		h.starts++
	}
	return ctx
}
func (h *pauseCallbackRecorder) OnEnd(context.Context, durable.RunInfo, any) {}
func (h *pauseCallbackRecorder) OnError(_ context.Context, info durable.RunInfo, err error) {
	if info.Kind == durable.KindStep {
		h.errors++
	}
}
func (h *pauseCallbackRecorder) OnStream(context.Context, durable.RunInfo, any) {}

func TestPausedStepClosesCallbackObservation(t *testing.T) {
	st := log.NewMemory()
	h := &pauseCallbackRecorder{}
	_, err := durable.Run(context.Background(), st, "cb-pause", func(c durable.Ctx) (int, error) {
		return durable.Step(c, "pause", func(ctx context.Context) (int, error) {
			return durable.Await[int](ctx.(durable.Ctx), "answer", nil)
		})
	}, durable.WithCallbacks(h))
	if err != nil {
		t.Fatal(err)
	}
	if h.starts != 1 || h.errors != 1 {
		t.Fatalf("starts=%d errors=%d", h.starts, h.errors)
	}
}
