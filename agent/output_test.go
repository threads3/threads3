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

func TestJSONAnswerCanonicalizesIntegralNumbers(t *testing.T) {
	got, err := agent.JSONAnswer(`{"n":1.0,"nested":[1e0,1.5]}`, json.RawMessage(`{"type":"object"}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"n":1,"nested":[1,1.5]}` {
		t.Fatalf("canonical JSON = %s", got)
	}
	var out struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(got, &out); err != nil || out.N != 1 {
		t.Fatalf("typed integer decode: %+v %v", out, err)
	}
}

func TestJSONAnswerPreservesMemberOrder(t *testing.T) {
	got, err := agent.JSONAnswer(`{"id":1,"ID":2}`, json.RawMessage(`{"type":"object"}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"id":1,"ID":2}` {
		t.Fatalf("member order changed: %s", got)
	}
}

func TestJSONAnswerRejectsDuplicateKeys(t *testing.T) {
	if _, err := agent.JSONAnswer(`{"n":1,"n":2}`, json.RawMessage(`{"type":"object"}`)); err == nil {
		t.Fatal("duplicate object key accepted")
	}
}
