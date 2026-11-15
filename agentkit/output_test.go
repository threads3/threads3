package agentkit_test

import (
	"encoding/json"
	"testing"

	"github.com/threads3/framework/agentkit"
)

func TestJSONAnswer(t *testing.T) {
	sch := json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`)
	for in, want := range map[string]string{
		`{"n": 1}`:                `{"n":1}`,
		"```json\n{\"n\":2}\n```": `{"n":2}`,
		"```\n{\"n\":3}```":       `{"n":3}`,
		`{"n":"x"}`:               "",
		`[1]`:                     "",
		`the answer is {"n":1}`:   "",
	} {
		got, err := agentkit.JSONAnswer(in, sch)
		if (want == "") != (err != nil) || string(got) != want {
			t.Errorf("%q: %s %v", in, got, err)
		}
	}
	if _, err := agentkit.JSONAnswer(`{"any":true}`, nil); err != nil {
		t.Errorf("no schema: %v", err)
	}
}
