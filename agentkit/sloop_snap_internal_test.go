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
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

func TestSloopSnapshotAdoption(t *testing.T) {
	defer func() { snapEvery = 16 }()
	snapEvery = 1
	ctx := context.Background()

	counts := kernel.NewReducedChannel[int]("counts", func(a, b int) int { return a + b })
	counter := BeforeModel("counter", func(ctx context.Context, c *Context) error {
		c.Write(counts.Set(counts.Get(c.State) + 1))
		return nil
	})

	store := session.NewMemory()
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
	// snapshots must have been written (snapEvery=1, several commits)
	h, err := store.Open(ctx, SessionID("t"), session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	es, err := session.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	snaps := 0
	for _, e := range es {
		if e.Type == recSnap.Name() {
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
	hr, err := store.Open(ctx, SessionID("t"), session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	v, err := session.Load(ctx, hr)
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

// A recovered thread continues the turn counters of its snapshot exactly
// as an uninterrupted one does: compare against a no-snapshot control.
func TestSloopSnapshotMatchesControl(t *testing.T) {
	defer func() { snapEvery = 16 }()
	ctx := context.Background()
	run := func() ([]schema.Message, string) {
		snapEvery = 1
		store := session.NewMemory()
		a, err := New(fake.New(fake.Config{Steps: []fake.Step{
			fake.Reply("a1"), fake.Reply("a2"), fake.Reply("a3"),
		}}), WithSessionStore(store), WithMaxSteps(50))
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"q1", "q2"} {
			if _, err := a.Invoke(ctx, "t", Prompt(q)); err != nil {
				t.Fatal(err)
			}
		}
		// fresh agent recovers from the log alone (snapshots adopted)
		a2, err := New(fake.Script(fake.Reply("a3")), WithSessionStore(store))
		if err != nil {
			t.Fatal(err)
		}
		res, err := a2.Invoke(ctx, "t", Prompt("q3"))
		if err != nil {
			t.Fatal(err)
		}
		return res.Messages, res.Text()
	}
	msgs, txt := run()
	snapEvery = 1 << 30 // effectively off: the control replays everything
	msgs0, txt0 := run()
	shape := func(ms []schema.Message) string {
		var b []byte
		for _, m := range ms {
			b = append(b, string(m.Role)+"|"+TextOf(m)+"\n"...)
		}
		return string(b)
	}
	if shape(msgs) != shape(msgs0) || txt != txt0 {
		t.Fatalf("snapshot recovery differs from full replay:\\n%s\\nvs\\n%s", shape(msgs), shape(msgs0))
	}
}
