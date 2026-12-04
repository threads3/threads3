package agentkit_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
)

// Host entries survive recovery: the same append written bare (the
// orphan test above) is hidden as torn, but AppendHost's trailing
// record claims it — and the continued turn sees the exchange.
func TestAppendHostEntriesSurviveRecovery(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	a, err := agentkit.New(fake.Script(fake.Reply("one"), fake.Reply("two")), agentkit.WithSessionStore(st))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	// The host stitches a virtual exchange into the log between runs.
	err = agentkit.AppendHost(ctx, st, "t",
		log.Message.MustNew(agentkit.UserText("host question")),
		log.Message.MustNew(agentkit.AssistantText("host answer")))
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
	st := log.NewMemory()
	err := agentkit.AppendHost(context.Background(), st, "t",
		log.TurnEnd.MustNew(log.TurnEndData{Reason: log.EndDone}))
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
	st := log.NewMemory()
	a, _ := agentkit.New(fake.Script(fake.Reply("one"), fake.Reply("two")), agentkit.WithSessionStore(st))
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	if err := agentkit.AppendHost(ctx, st, "t", log.Message.MustNew(agentkit.UserText("host note"))); err != nil {
		t.Fatal(err)
	}
	// Simulate a torn worker append after it: a bare message, no outcome.
	h, err := st.Open(ctx, "t", log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, log.Message.MustNew(agentkit.AssistantText("torn half"))); err != nil {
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

func TestHostCompactionReachesNextModelRequest(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two")}})
	a, err := agentkit.New(m, agentkit.WithSessionStore(st))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "compact-host", agentkit.Prompt("first secret")); err != nil {
		t.Fatal(err)
	}
	err = agentkit.AppendHost(ctx, st, "compact-host", log.Compaction.MustNew(log.CompactionData{Summary: "compressed history"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "compact-host", agentkit.Prompt("second")); err != nil {
		t.Fatal(err)
	}
	if len(m.Requests()) != 2 {
		t.Fatalf("requests = %d", len(m.Requests()))
	}
	var sawSummary, sawFirst bool
	for _, msg := range m.Requests()[1].Messages {
		text := agentkit.TextOf(msg)
		sawSummary = sawSummary || strings.Contains(text, "compressed history")
		sawFirst = sawFirst || strings.Contains(text, "first secret")
	}
	if !sawSummary || sawFirst {
		t.Fatalf("compacted request mismatch: summary=%v first=%v", sawSummary, sawFirst)
	}
}
