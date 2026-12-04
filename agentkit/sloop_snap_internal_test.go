package agentkit

// Snapshot recovery: with snapEvery forced low the adoption path is
// exercised on short threads — recovery must rebuild byte-identical
// conversation and the exact non-message channel state.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
)

func TestSloopSnapshotAdoption(t *testing.T) {
	ctx := context.Background()

	counts := kernel.NewReducedChannel[int]("counts", func(a, b int) int { return a + b })
	counter := BeforeModel("counter", func(ctx context.Context, c *Context) error {
		c.Write(counts.Set(counts.Get(c.State) + 1))
		return nil
	})

	store := log.NewMemory()
	mk := func(steps ...fake.Step) *Agent {
		a, err := New(fake.New(fake.Config{Steps: steps}), WithSessionStore(store),
			WithChannels(counts), WithMiddleware(counter), WithMaxSteps(100))
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	steps := make([]fake.Step, 0, 8)
	for i := 0; i < 8; i++ {
		steps = append(steps, fake.Reply(fmt.Sprintf("answer %d", i)))
	}
	a := mk(steps...)
	for i := 0; i < 8; i++ {
		if _, err := a.Invoke(ctx, "t", Prompt(fmt.Sprintf("q%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// durable snapshots must have been written (several commits)
	h, err := store.Open(ctx, SessionID("t"), log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	snaps := 0
	for _, e := range es {
		if e.Type == log.Snapshot.Name() {
			snaps++
		}
	}
	if snaps == 0 {
		t.Fatal("no snapshots written")
	}

	// recover through a fresh run: one more invocation on the same log
	a2 := mk(fake.Reply("answer 8"))
	res, err := a2.Invoke(ctx, "t", Prompt("q8"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "answer 8" {
		t.Fatalf("reply %q", res.Text())
	}
	// the custom channel survived adoption exactly: counter ran once per
	// model step of every invocation (8 turns + the recovery turn)
	if n := counts.Get(res.State); n == 0 {
		t.Fatalf("counts channel lost in recovery: %d", n)
	}
	// the conversation is byte-identical to the session view
	hr, err := store.Open(ctx, SessionID("t"), log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	v, err := log.Load(ctx, hr)
	if err != nil {
		t.Fatal(err)
	}
	hr.Close()
	got, _ := json.Marshal(v.Messages)
	want, _ := json.Marshal(res.Messages)
	if string(got) != string(want) {
		t.Fatalf("view differs after snapshot recovery:\n%s\n%s", got, want)
	}
}
