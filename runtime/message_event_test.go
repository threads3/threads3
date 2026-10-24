package runtime_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// message.completed carries the model call's timing, model and usage so
// traces need no guesswork.
func TestMessageCompletedCarriesCallTiming(t *testing.T) {
	msg := textMsg("hello")
	msg.Usage = &schema.Usage{InputTokens: 7, OutputTokens: 3, Known: true}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: msg}}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	before := time.Now().Add(-time.Second)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	ch, err := e.Watch(waitCtx(t), ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for ev := range ch {
		if ev.Type != schema.EventMessageCompleted {
			continue
		}
		var d struct {
			Model      string        `json:"model"`
			StartedAt  string        `json:"started_at"`
			DurationMS int64         `json:"duration_ms"`
			Usage      *schema.Usage `json:"usage"`
		}
		if err := json.Unmarshal(ev.Data, &d); err != nil {
			t.Fatal(err)
		}
		at, err := time.Parse(time.RFC3339Nano, d.StartedAt)
		if err != nil || at.Before(before) || d.DurationMS < 0 || d.Model == "" || d.Usage == nil || d.Usage.InputTokens != 7 {
			t.Fatalf("message.completed data = %+v (err %v)", d, err)
		}
		found = true
	}
	if !found {
		t.Fatal("no message.completed event")
	}
}
