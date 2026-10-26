package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// EventSink must see exactly the committed events: every persisted event
// once, none from a rolled-back transaction.
func TestEventSinkSeesOnlyCommittedEvents(t *testing.T) {
	var mu sync.Mutex
	seen := map[int64]int{}
	var phantom bool
	cfg := runtime.Config{
		Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{
			{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
			{Message: textMsg("done")},
		}})},
		Tools: regWith(t, funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})),
		Workdir: t.TempDir(), Retry: fastRetry(),
		EventSink: func(scope string, ev schema.Event) {
			mu.Lock()
			defer mu.Unlock()
			if ev.Type == "test.rolledback" {
				phantom = true
			}
			seen[ev.Seq]++
		},
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	if err := runtime.AppendEventInTx(e, schema.Event{Scope: "local", RunID: ref.RunID, Type: "test.rolledback"}, errors.New("boom")); err == nil {
		t.Fatal("expected the tx error")
	}
	evs, err := e.ReadEvents(context.Background(), ref.RunID, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if phantom {
		t.Fatal("sink received an event from a rolled-back transaction")
	}
	for _, ev := range evs {
		if ev.Provisional {
			continue
		}
		if seen[ev.Seq] != 1 {
			t.Fatalf("event seq %d (%s) delivered %d times", ev.Seq, ev.Type, seen[ev.Seq])
		}
	}
	if seen[0] != 0 {
		t.Fatalf("%d events delivered without a seq", seen[0])
	}
	_ = store.RunSucceeded
}
