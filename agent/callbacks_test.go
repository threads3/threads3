package agent_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/threads3/threads3/agent"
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
}
