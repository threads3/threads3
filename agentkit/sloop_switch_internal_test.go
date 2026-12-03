package agentkit

import (
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
)

// The session log is the only thread runtime: a bare agent gets an
// in-memory session store by default — the checkpoint mode is retired.
func TestSessionIsTheOnlyRuntime(t *testing.T) {
	a, err := New(fake.Script(fake.Reply("ok")))
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.sessions == nil {
		t.Fatal("no session store: the session loop is the only runtime")
	}
}
