package agentkit

import (
	"os"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
)

// The suite's session switch really moves agents onto the session loop.
func TestSessionSwitch(t *testing.T) {
	a, err := New(fake.Script(fake.Reply("ok")))
	if err != nil {
		t.Fatal(err)
	}
	if want := os.Getenv("THREADS3_AGENTKIT_SESSION") == "1"; (a.cfg.sessions != nil) != want {
		t.Fatalf("session mode %v, want %v", a.cfg.sessions != nil, want)
	}
}
