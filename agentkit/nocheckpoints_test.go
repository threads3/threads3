package agentkit_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/session"
)

// Session-mode agents fail every kernel-checkpoint operation loud
// (ErrNoCheckpoints) instead of silently writing to a saver nothing
// reads — and the failure must not affect the session loop itself.
func TestSessionModeCheckpointOpsFailLoud(t *testing.T) {
	a, err := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{text("hi")}}),
		agentkit.WithSessionStore(session.NewMemory()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("go"))
	if err != nil || res.Text() != "hi" {
		t.Fatalf("session loop broken: %v %q", err, res.Text())
	}
	g := a.Graph()
	if _, err := g.UpdateState(ctx, kernel.Config{ThreadID: "t1"}, "", agentkit.Messages.Set(nil)); !errors.Is(err, agentkit.ErrNoCheckpoints) {
		t.Fatalf("UpdateState: %v", err)
	}
	if _, err := g.GetState(ctx, kernel.Config{ThreadID: "t1"}); !errors.Is(err, agentkit.ErrNoCheckpoints) {
		t.Fatalf("GetState: %v", err)
	}
	if _, err := g.History(ctx, "t1", 1); !errors.Is(err, agentkit.ErrNoCheckpoints) {
		t.Fatalf("History: %v", err)
	}
	if !strings.Contains(agentkit.ErrNoCheckpoints.Error(), "AppendHost") {
		t.Fatalf("error does not point at the replacement: %v", agentkit.ErrNoCheckpoints)
	}
}
