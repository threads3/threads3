package agent_test

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/agent"
)

func TestJSONAnswerPreservesLargeInteger(t *testing.T) {
	got, err := agent.JSONAnswer(`{"n":9007199254740993}`, json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"n":9007199254740993}` {
		t.Fatalf("JSONAnswer changed the number: %s", got)
	}
}
