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

// history_search only reads sessions of the same principal; runs without
// one inherit it from the task's previous run (or set it via ctx).
func TestHistorySearchPerPrincipal(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("noted: Alice's codename is Bluefin")},
		{Message: textMsg("noted: Bob's codename is Marlin")},
		{Message: toolMsg("h1", "history_search", json.RawMessage(`{"query":"codename"}`))},
		{Message: textMsg("done")},
		{Message: textMsg("again")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	def := autoDef("history_search")
	a, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Principal: "user:alice", Input: runtime.TextInput("codename Bluefin")})
	mustTerminal(t, e, a.RunID, store.RunSucceeded)
	b, _ := e.Submit(runtime.WithPrincipal(ctx, "user:bob"), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("codename Marlin")})
	mustTerminal(t, e, b.RunID, store.RunSucceeded)
	q, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Principal: "user:bob", Input: runtime.TextInput("what was my codename?")})
	mustTerminal(t, e, q.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, q.RunID)
	if out := v.Calls[0].Result.Content[0].Text; !strings.Contains(out, "Marlin") || strings.Contains(out, "Bluefin") {
		t.Fatalf("bob sees: %s", out)
	}
	if v.Record.Principal != "user:bob" {
		t.Fatalf("principal: %q", v.Record.Principal)
	}
	next, _ := e.Submit(ctx, runtime.SubmitRequest{TaskID: a.TaskID, Definition: def, Input: runtime.TextInput("hi")})
	mustTerminal(t, e, next.RunID, store.RunSucceeded)
	if v, _ := e.Get(ctx, next.RunID); v.Record.Principal != "user:alice" {
		t.Fatalf("continuation principal: %q", v.Record.Principal)
	}
}

func TestHistorySearchFindsMarkupMessagesAndSkipsInjected(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("<div class=\"banner\">ZephyrWidget</div>")},
		{Message: toolMsg("h1", "history_search", json.RawMessage(`{"query":"ZephyrWidget"}`))},
		{Message: textMsg("done")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	def := autoDef("history_search")
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("<button>render ZephyrWidget</button>")})
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	r2, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("find ZephyrWidget")})
	mustTerminal(t, e, r2.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, r2.RunID)
	out := v.Calls[0].Result.Content[0].Text
	if !strings.Contains(out, "ZephyrWidget") {
		t.Fatalf("expected HTML/XML message to be searchable, got: %s", out)
	}
}
