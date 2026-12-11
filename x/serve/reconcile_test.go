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

func TestDurableReconcileVerdictCanonicalizesEmptyEntries(t *testing.T) {
	nullEntries, err := durableReconcileVerdict(ReconcileVerdict{Applied: true, Result: json.RawMessage(`{"result":{"content":[{"type":"text","text":"charged"}]},"entries":null}`)})
	if err != nil {
		t.Fatal(err)
	}
	emptyEntries, err := durableReconcileVerdict(ReconcileVerdict{Applied: true, Result: json.RawMessage(`{"result":{"content":[{"type":"text","text":"charged"}]},"entries":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	nullWire, err := json.Marshal(nullEntries.Result)
	if err != nil {
		t.Fatal(err)
	}
	emptyWire, err := json.Marshal(emptyEntries.Result)
	if err != nil {
		t.Fatal(err)
	}
	if string(nullWire) != string(emptyWire) {
		t.Fatalf("empty retry outcome differs: null=%s empty=%s", nullWire, emptyWire)
	}
}

func TestDecodeReconcileResultRejectsFlatResultWithEntries(t *testing.T) {
	raw := json.RawMessage(`{"content":[{"type":"text","text":"charged"}],"is_error":true,"entries":[]}`)
	if _, err := decodeReconcileResult(raw); err == nil {
		t.Fatal("mixed flat tool result and entries envelope was accepted")
	}
}
