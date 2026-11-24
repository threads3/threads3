package store_test

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/store"
)

func TestStoreStatusHelpers(t *testing.T) {
	for _, s := range []string{store.RunSucceeded, store.RunFailed, store.RunCancelled} {
		if !store.TerminalRun(s) {
			t.Errorf("TerminalRun(%q) = false, want true", s)
		}
	}
	for _, s := range []string{store.RunQueued, store.RunRunning, store.RunWaiting, store.RunDraining} {
		if store.TerminalRun(s) {
			t.Errorf("TerminalRun(%q) = true, want false", s)
		}
	}
	for _, s := range []string{store.CallSucceeded, store.CallFailed, store.CallDenied, store.CallCancelled} {
		if !store.CallHasResult(s) {
			t.Errorf("CallHasResult(%q) = false, want true", s)
		}
	}
	for _, s := range []string{store.CallPrepared, store.CallAwaitingApproval, store.CallDispatching, store.CallUnknown} {
		if store.CallHasResult(s) {
			t.Errorf("CallHasResult(%q) = true, want false", s)
		}
	}
	if !store.KVFilterExact(map[string]json.RawMessage{"tag": json.RawMessage(`"v1"`), "n": json.RawMessage(`3`), "ok": json.RawMessage(`true`)}) {
		t.Error("scalar filter should be exact")
	}
	if store.KVFilterExact(map[string]json.RawMessage{"nested": json.RawMessage(`{"a":1}`)}) {
		t.Error("nested object filter should not be exact")
	}
}
