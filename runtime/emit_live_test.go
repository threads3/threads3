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
	"github.com/threads3/framework/tool"
)

// A tool-emitted event must reach live watchers while the tool is still
// running (live command output), not only at the next state commit.
func TestToolEmittedEventsReachWatchersWhileRunning(t *testing.T) {
	release := make(chan struct{})
	slow := funcTool("slow", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		c.Emit(schema.EventToolOutput, map[string]any{"call_id": c.CallID, "seq": 1, "chunk": "step 1\n"})
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
		return tool.TextResult("done", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "slow", json.RawMessage(`{}`))},
		{Message: textMsg("ok")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t, slow))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("slow"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := e.Watch(waitCtx(t), ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.After(5 * time.Second)
	for got := false; !got; {
		select {
		case ev := <-ch:
			switch ev.Type {
			case schema.EventToolOutput:
				got = true
			case schema.EventToolCompleted:
				t.Fatal("tool.completed before the emitted event was delivered")
			}
		case <-deadline:
			close(release)
			t.Fatal("emitted event was not delivered while the tool was running")
		}
	}
	close(release)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}
