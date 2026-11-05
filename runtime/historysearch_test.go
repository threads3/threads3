package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// Design 22 F6: history_search finds an earlier session of the agent.
func TestHistorySearch(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("noted: the launch codename is Bluefin")},
		{Message: toolMsg("h1", "history_search", json.RawMessage(`{"query":"codename"}`))},
		{Message: textMsg("done")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("history_search"), Input: runtime.TextInput("remember the codename")})
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	r2, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef("history_search"), Input: runtime.TextInput("what was it?")})
	mustTerminal(t, e, r2.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, r2.RunID)
	out := v.Calls[0].Result.Content[0].Text
	if !strings.Contains(out, "Bluefin") || !strings.Contains(out, r1.TaskID) {
		t.Fatalf("result: %s", out)
	}
}
