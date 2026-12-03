package agentkit_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/session"
)

// Host entries survive recovery: the same append written bare (the
// orphan test above) is hidden as torn, but AppendHost's trailing
// record claims it — and the continued turn sees the exchange.
func TestAppendHostEntriesSurviveRecovery(t *testing.T) {
	ctx := context.Background()
	st := session.NewMemory()
	a, err := agentkit.New(fake.Script(fake.Reply("one"), fake.Reply("two")), agentkit.WithSessionStore(st))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	// The host stitches a virtual exchange into the log between runs.
	err = agentkit.AppendHost(ctx, st, "t",
		session.Message.MustNew(agentkit.UserText("host question")),
		session.Message.MustNew(agentkit.AssistantText("host answer")))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("second"))
	if err != nil || res.Text() != "two" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	var foundQ, foundA bool
	for _, m := range res.Messages {
		if strings.Contains(agentkit.TextOf(m), "host question") {
			foundQ = true
		}
		if strings.Contains(agentkit.TextOf(m), "host answer") {
			foundA = true
		}
	}
	if !foundQ || !foundA {
		t.Fatalf("host exchange missing from the thread: q=%v a=%v", foundQ, foundA)
	}
	checkSessionView(t, st, "t", res)
}

// Scheduler types are refused: a host may write conversation, never
// forge execution state.
func TestAppendHostRefusesSchedulerEntries(t *testing.T) {
	st := session.NewMemory()
	err := agentkit.AppendHost(context.Background(), st, "t",
		session.TurnEnd.MustNew(session.TurnEndData{Reason: session.EndDone}))
	if err == nil || !strings.Contains(err.Error(), "scheduler") {
		t.Fatalf("want a scheduler-type refusal, got %v", err)
	}
	if err := agentkit.AppendHost(context.Background(), st, "t"); err == nil {
		t.Fatal("an empty batch must fail")
	}
}

// A claimed batch and a torn one in the same log: the host's entries
// stay, the unclaimed stray is hidden — one rule for both writers.
func TestAppendHostAndTornCoexist(t *testing.T) {
	ctx := context.Background()
	st := session.NewMemory()
	a, _ := agentkit.New(fake.Script(fake.Reply("one"), fake.Reply("two")), agentkit.WithSessionStore(st))
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	if err := agentkit.AppendHost(ctx, st, "t", session.Message.MustNew(agentkit.UserText("host note"))); err != nil {
		t.Fatal(err)
	}
	// Simulate a torn worker append after it: a bare message, no outcome.
	h, err := st.Open(ctx, "t", session.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, session.Message.MustNew(agentkit.AssistantText("torn half"))); err != nil {
		t.Fatal(err)
	}
	h.Close()
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("second"))
	if err != nil {
		t.Fatal(err)
	}
	var host, torn bool
	for _, m := range res.Messages {
		host = host || strings.Contains(agentkit.TextOf(m), "host note")
		torn = torn || strings.Contains(agentkit.TextOf(m), "torn half")
	}
	if !host {
		t.Fatal("host entry lost")
	}
	if torn {
		t.Fatal("torn entry reached the thread")
	}
}
