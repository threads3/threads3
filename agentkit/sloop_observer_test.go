package agentkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

// collectCommits gathers the commits a commit observer receives.
type collectCommits struct {
	mu  chan struct{}
	cs  []agentkit.Commit
	err error
}

func newCollect() *collectCommits { return &collectCommits{mu: make(chan struct{}, 1)} }

func (c *collectCommits) fn(ctx context.Context, cm agentkit.Commit) error {
	c.mu <- struct{}{}
	defer func() { <-c.mu }()
	c.cs = append(c.cs, cm)
	return c.err
}

func observerTools(reads, sends *atomic.Int32) (tool.Tool, tool.Tool) {
	read := tool.ReadOnly("lookup", "lookup value", func(_ context.Context, in lookupIn) (string, error) {
		reads.Add(1)
		return "val:" + in.Key, nil
	})
	send := tool.External("send_mail", "send mail", func(_ context.Context, in sendIn) (string, error) {
		sends.Add(1)
		return "sent:" + in.To, nil
	})
	return read, send
}

func observerAgent(t *testing.T, st session.Store, c *collectCommits) (*agentkit.Agent, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var reads, sends atomic.Int32
	read, send := observerTools(&reads, &sends)
	a, err := agentkit.New(chaosModel(), agentkit.WithSessionStore(st), agentkit.WithTools(read, send),
		agentkit.WithCommitObserver(c.fn))
	if err != nil {
		t.Fatal(err)
	}
	return a, &reads, &sends
}

// The observer receives every step's commits in order: the model reply,
// one per tool call (with call and result), the closing reply — each
// after its step is durable.
func TestCommitObserverDeliversSteps(t *testing.T) {
	ctx := context.Background()
	c := newCollect()
	a, reads, sends := observerAgent(t, session.NewMemory(), c)
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	_ = reads
	_ = sends
	if res.Text() != "all done" {
		t.Fatalf("text %q", res.Text())
	}
	var kinds []string
	for _, cm := range c.cs {
		kinds = append(kinds, cm.Node)
		if cm.Replay {
			t.Fatalf("live commit marked replay: %+v", cm)
		}
		if cm.Thread != "t" {
			t.Fatalf("thread %q", cm.Thread)
		}
	}
	want := []string{"model", "tools", "tools", "tools", "model"}
	if len(kinds) != len(want) {
		t.Fatalf("nodes %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("nodes %v, want %v", kinds, want)
		}
	}
	// the tool commits carry their call, result and result message
	seen := map[string]bool{}
	for _, cm := range c.cs[1:4] {
		if cm.Call == nil || cm.Result == nil {
			t.Fatalf("tool commit without call/result: %+v", cm)
		}
		if len(cm.Messages) != 1 {
			t.Fatalf("tool commit messages %d", len(cm.Messages))
		}
		seen[cm.Call.ID] = true
	}
	for _, id := range []string{"c1", "c2", "c3"} {
		if !seen[id] {
			t.Fatalf("no commit for call %s (have %v)", id, seen)
		}
	}
	// the closing model commit carries the reply
	last := c.cs[len(c.cs)-1]
	if len(last.Messages) == 0 || last.Messages[len(last.Messages)-1].Content[0].Text != "all done" {
		t.Fatalf("last commit %+v", last)
	}
}

// An observer error is noted and the run continues: the log already
// holds the step.
func TestCommitObserverErrorDoesNotFailTheRun(t *testing.T) {
	ctx := context.Background()
	c := newCollect()
	c.err = errors.New("projection exploded")
	a, _, _ := observerAgent(t, session.NewMemory(), c)
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "all done" {
		t.Fatalf("text %q", res.Text())
	}
	if len(c.cs) == 0 {
		t.Fatal("the observer still received the commits")
	}
}

// Without an observer nothing captures commits: the capture context is
// absent, so project() takes no extra cost (behavioral smoke: the run
// is unaffected).
func TestSessionLoopNoObserverRunsPlain(t *testing.T) {
	ctx := context.Background()
	var rr, ss atomic.Int32
	a := chaosAgent(t, session.NewMemory(), &rr, &ss)
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || res.Text() != "all done" {
		t.Fatalf("%v %q", err, res.Text())
	}
}

// kernel-mode construction rejects neither option; the observer simply
// never fires there.
func TestCommitObserverSilentInKernelMode(t *testing.T) {
	ctx := context.Background()
	c := newCollect()
	var rr atomic.Int32
	read, _ := observerTools(&rr, &atomic.Int32{})
	a, err := agentkit.New(chaosModel(), agentkit.WithTools(read),
		agentkit.WithCheckpointer(checkpoint.NewMemory()), agentkit.WithCommitObserver(c.fn))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(c.cs) != 0 {
		t.Fatalf("observer fired in kernel mode: %d commits", len(c.cs))
	}
}

// A step whose tasks finish in different invocations (one call paused
// for approval after the other completed) still delivers every commit:
// the earlier task's is reconstructed from the log — call input scanned
// back out of the conversation, result from its message.
func TestCommitObserverReconstructsAcrossInvocations(t *testing.T) {
	ctx := context.Background()
	var weather, sends atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			sends.Add(1)
			return tool.TextResult("sent", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "weather", `{"city":"Oslo"}`}, [3]string{"c2", "send_email", `{"to":"a"}`}),
		text("done"),
	}})
	st := session.NewMemory()
	c := newCollect()
	build := func() *agentkit.Agent {
		a, err := agentkit.New(m, agentkit.WithSessionStore(st), agentkit.WithTools(weatherTool(&weather), send),
			agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {}})),
			agentkit.WithCommitObserver(c.fn))
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	res, err := build().Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("first: %v %v", err, res.Interrupts)
	}
	live := len(c.cs)
	// resume in a fresh agent (a new process): the step commits there
	snap, err := build().State(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	res, err = build().Invoke(ctx, "t", agentkit.ApproveAll(&agentkit.Result{Interrupts: snap.Interrupts}))
	if err != nil || res.Text() != "done" {
		t.Fatalf("resumed: %v %q", err, res.Text())
	}
	// collect everything delivered for tool calls since the first invoke
	var tools []agentkit.Commit
	for _, cm := range c.cs[live:] {
		if cm.Node == "tools" && !cm.Replay {
			tools = append(tools, cm)
		}
	}
	if len(tools) != 2 {
		t.Fatalf("tool commits %d, want 2: %+v", len(tools), tools)
	}
	byID := map[string]agentkit.Commit{}
	for _, cm := range tools {
		if cm.Call == nil {
			t.Fatalf("commit without call: %+v", cm)
		}
		byID[cm.Call.ID] = cm
	}
	w, ok := byID["c1"]
	if !ok {
		t.Fatalf("weather commit missing: %v", byID)
	}
	if string(w.Call.Input) != `{"city":"Oslo"}` {
		t.Fatalf("reconstructed input %s", w.Call.Input)
	}
	if w.Result == nil || len(w.Messages) != 1 {
		t.Fatalf("reconstructed result %+v", w)
	}
	if _, ok := byID["c2"]; !ok {
		t.Fatalf("send commit missing: %v", byID)
	}
}

// Reopening a thread re-delivers the commits the recovery scan replays,
// marked Replay, before any live ones — the host's cursor drops what it
// already projected.
func TestCommitObserverReplayRedelivers(t *testing.T) {
	ctx := context.Background()
	st := session.NewMemory()
	c := newCollect()
	a, _, _ := observerAgent(t, st, c)
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || res.Text() != "all done" {
		t.Fatalf("%v %q", err, res.Text())
	}
	liveCount := len(c.cs)
	if liveCount == 0 {
		t.Fatal("no live commits")
	}
	// a new invocation on the same log: replay re-delivers history
	c2 := newCollect()
	a2, _, _ := observerAgent(t, st, c2)
	if _, err := a2.State(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if len(c2.cs) == 0 {
		t.Fatal("no replay deliveries")
	}
	for _, cm := range c2.cs {
		if !cm.Replay {
			t.Fatalf("re-delivered commit not marked replay: %+v", cm)
		}
	}
	// the replayed sequence covers the same nodes as the live one
	var nodes []string
	for _, cm := range c2.cs {
		nodes = append(nodes, cm.Node)
	}
	want := []string{"model", "tools", "tools", "tools", "model"}
	if len(nodes) != len(want) {
		t.Fatalf("replayed nodes %v want %v", nodes, want)
	}
	// replayed tool commits carry call and result again
	for _, cm := range c2.cs {
		if cm.Node != "tools" {
			continue
		}
		if cm.Call == nil || cm.Result == nil || len(cm.Messages) != 1 {
			t.Fatalf("replayed tool commit incomplete: %+v", cm)
		}
		if len(cm.Call.Input) == 0 {
			t.Fatalf("replayed call lost its input: %+v", cm.Call)
		}
	}
}
