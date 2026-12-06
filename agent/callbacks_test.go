package agent_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/tool"
)

type recordHandler struct {
	mu     sync.Mutex
	events []string
}

func (h *recordHandler) add(s string) { h.mu.Lock(); h.events = append(h.events, s); h.mu.Unlock() }
func (h *recordHandler) OnStart(ctx context.Context, info agent.RunInfo, input any) context.Context {
	h.add("start:" + string(info.Kind) + ":" + info.Name)
	return context.WithValue(ctx, struct{ k string }{"seen"}, true)
}
func (h *recordHandler) OnEnd(ctx context.Context, info agent.RunInfo, output any) {
	h.add("end:" + string(info.Kind) + ":" + info.Name)
}
func (h *recordHandler) OnError(ctx context.Context, info agent.RunInfo, err error) {
	h.add("error:" + string(info.Kind) + ":" + info.Name)
}
func (h *recordHandler) OnStream(ctx context.Context, info agent.RunInfo, chunk any) {
	h.add("stream:" + string(info.Kind))
}

func (h *recordHandler) count(sub string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, e := range h.events {
		if e == sub {
			n++
		}
	}
	return n
}

func TestCallbacksObserveAgentModelToolOnceAcrossMemoizedRetry(t *testing.T) {
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("found", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "lookup", `{}`), textStep("done"),
	}})
	h := &recordHandler{}
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Tools: []tool.Tool{lookup},
		Middleware: []agent.Middleware{agent.WithCallbacks(h)}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "cb", agent.Input{Key: "same", Messages: agent.Prompt("hi").Messages})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		event string
		n     int
	}{
		{"start:agent:", 1}, {"end:agent:", 1}, {"start:model:fake:fake", 2}, {"end:model:fake:fake", 2},
		{"start:tool:lookup", 1}, {"end:tool:lookup", 1},
	} {
		if got := h.count(want.event); got != want.n {
			t.Fatalf("%s got %d want %d; events %v", want.event, got, want.n, h.events)
		}
	}
	if _, err = a.Invoke(context.Background(), res.Thread, agent.Input{Key: "same", Messages: agent.Prompt("hi").Messages}); err != nil {
		t.Fatal(err)
	}
	if got := h.count("start:model:fake:fake"); got != 2 {
		t.Fatalf("memoized retry duplicated model callbacks: %d %v", got, h.events)
	}
	if got := h.count("start:agent:"); got != 1 {
		t.Fatalf("memoized retry replay agent callback not suppressed: %d %v", got, h.events)
	}
	if _, err := a.Continue(context.Background(), res.Thread); err != nil {
		t.Fatal(err)
	}
	if got := h.count("start:tool:lookup"); got != 1 {
		t.Fatalf("durable replay duplicated tool callback: %d %v", got, h.events)
	}
	if got := h.count("start:model:fake:fake"); got != 2 {
		t.Fatalf("durable replay duplicated model callback: %d %v", got, h.events)
	}
}

type panicHandler struct{}

func (panicHandler) OnStart(ctx context.Context, info agent.RunInfo, input any) context.Context {
	panic("boom")
}
func (panicHandler) OnEnd(context.Context, agent.RunInfo, any)     { panic("boom") }
func (panicHandler) OnError(context.Context, agent.RunInfo, error) { panic("boom") }
func (panicHandler) OnStream(context.Context, agent.RunInfo, any)  { panic("boom") }

func TestCallbackPanicDoesNotAffectExecution(t *testing.T) {
	a, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}}), Middleware: []agent.Middleware{agent.WithCallbacks(panicHandler{})}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "panic-callback", agent.Prompt("hi"))
	if err != nil || messageText(res.Message) != "ok" {
		t.Fatalf("res %+v err %v", res, err)
	}
}

func TestPausedToolClosesCallbackObservation(t *testing.T) {
	pause := tool.Func(tool.Spec{Name: "pause", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(ctx context.Context, call tool.Call) (tool.Result, error) {
		dc, ok := durable.FromContext(ctx)
		if !ok {
			return tool.Result{}, nil
		}
		_, err := durable.Await[string](dc, "approval", nil)
		return tool.TextResult("approved", false), err
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "pause", `{}`), textStep("done")}})
	h := &recordHandler{}
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Tools: []tool.Tool{pause}, Middleware: []agent.Middleware{agent.WithCallbacks(h)}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "cb-tool-pause", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Pending) == 0 {
		t.Fatalf("expected pending result %+v", res)
	}
	if got := h.count("error:tool:pause"); got != 1 {
		t.Fatalf("tool error callbacks %d events %v", got, h.events)
	}
}

func TestPanickingModelClosesCallbackObservation(t *testing.T) {
	panicMW := agent.MiddlewareFuncs("panic-model", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(context.Context, *agent.ModelRequest) (*agent.ModelResponse, error) {
			panic("model boom")
		}
	}})
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}})
	h := &recordHandler{}
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Middleware: []agent.Middleware{panicMW, agent.WithCallbacks(h)}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Invoke(context.Background(), "cb-model-panic", agent.Prompt("hi"))
	if err == nil {
		t.Fatal("expected panic error")
	}
	if got := h.count("error:model:fake:fake"); got != 1 {
		t.Fatalf("model error callbacks %d events %v", got, h.events)
	}
}
