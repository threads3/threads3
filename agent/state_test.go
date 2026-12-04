package agent

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/log"
)

func TestStateGetUsesOnlyLatestValue(t *testing.T) {
	type value struct {
		Keep int `json:"keep"`
		Drop int `json:"drop,omitempty"`
	}
	state := NewState[value]("test.state")
	first, err := stateEntry.New(stateData{Name: state.Name(), Value: json.RawMessage(`{"keep":1,"drop":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	latest, err := stateEntry.New(stateData{Name: state.Name(), Value: json.RawMessage(`{"keep":3}`)})
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := state.Get([]log.Entry{first, latest})
	if err != nil || !found {
		t.Fatalf("Get: %+v found=%v err=%v", got, found, err)
	}
	if got.Keep != 3 || got.Drop != 0 {
		t.Fatalf("Get merged an old value: %+v", got)
	}
}
