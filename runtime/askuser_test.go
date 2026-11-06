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

// ask_user waits for the person even in full-auto; approving with an
// answer returns it to the agent; a model-filled answer is refused.
func TestAskUser(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("q0", "ask_user", json.RawMessage(`{"question":"Which plan?","answer":"I guess A"}`))},
		{Message: toolMsg("q1", "ask_user", json.RawMessage(`{"question":"Which plan?","options":["A","B"]}`))},
		{Message: textMsg("going with B")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("ask_user"), Input: runtime.TextInput("upgrade me")})
	waitFor(t, "waits for the answer", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		return v.Record.Status == store.RunWaiting && len(v.Pending) == 1
	})
	if err := e.Decide(context.Background(), runtime.Decision{CallID: "q1", Approve: true,
		Input: json.RawMessage(`{"question":"Which plan?","options":["A","B"],"answer":"B"}`)}); err != nil {
		t.Fatal(err)
	}
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	_ = v
	full, _ := e.Get(context.Background(), ref.RunID)
	if !strings.Contains(callText(full, 0), "do not fill") || callText(full, 1) != "The user answered: B" {
		t.Fatalf("calls: %q | %q", callText(full, 0), callText(full, 1))
	}
}
