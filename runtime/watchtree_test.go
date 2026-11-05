package runtime_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// Design 22 F5: WatchTree forwards a sub-agent's events with its path.
func TestWatchTree(t *testing.T) {
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		switch lastUserText(req) {
		case "go":
			return &oneShot{msg: toolMsg("t1", "task", json.RawMessage(`{"description":"look into the child side","prompt":"kid"}`))}
		case "kid":
			return text("child says hi")
		}
		return text("parent done")
	}}
	e := collabEngine(t, rm, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("task"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := e.WatchTree(ctx, ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	childFinished, rootFinished := false, false
	for ev := range ch {
		if ev.Type != schema.EventRunFinished {
			continue
		}
		if ev.RunID == ref.RunID {
			if len(ev.Path) != 0 {
				t.Fatalf("root event with a path: %+v", ev.Path)
			}
			rootFinished = true
		} else if len(ev.Path) == 1 && ev.Path[0] == "t1" {
			childFinished = true
		}
	}
	if !childFinished || !rootFinished {
		t.Fatalf("child finished %v, root finished %v", childFinished, rootFinished)
	}
}
