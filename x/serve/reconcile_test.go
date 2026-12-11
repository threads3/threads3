package serve

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
)

func TestDurableReconcileVerdictKeepsEntriesWithoutResult(t *testing.T) {
	state, err := log.VersionChange.New(log.VersionData{ChangeID: "middleware/state", Min: 1, Max: 2, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	state.ID = "middleware-entry"
	state.Seq = 7
	state.Time = time.Unix(1, 0).UTC()
	stateJSON, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"entries":[` + string(stateJSON) + `]}`)
	verdict, err := durableReconcileVerdict(ReconcileVerdict{Applied: true, Result: raw})
	if err != nil {
		t.Fatal(err)
	}
	outcome, ok := verdict.Result.(agent.ToolOutcome)
	if !ok || len(outcome.Entries) != 1 || outcome.Entries[0].ID != "middleware-entry" {
		t.Fatalf("entries-only verdict decoded as %#v", verdict.Result)
	}
}
