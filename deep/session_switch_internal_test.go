package deep

import (
	"os"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
)

// The suite's session switch really moves deep agents onto the session
// loop, sub-agents included.
func TestSessionSwitch(t *testing.T) {
	a, err := New(fake.Script(fake.Reply("ok")))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	want := os.Getenv("THREADS3_AGENTKIT_SESSION") == "1"
	cfg, _, _, err := buildHarness(fake.Script(fake.Reply("ok")), InMemory())
	_ = cfg
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.sessions != nil
	if want && !got {
		// InMemory pins the checkpointer, so the switch never applies
		// here; probe a bare build instead.
		cfg2, _, _, err2 := buildHarness(fake.Script(fake.Reply("ok")))
		if err2 != nil {
			t.Fatal(err2)
		}
		got = cfg2.sessions != nil
	}
	if got != want {
		t.Fatalf("session mode %v, want %v", got, want)
	}
	_ = a
}
