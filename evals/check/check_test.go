package check_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/threads3/framework/evals/check"
)

func TestEvaluate(t *testing.T) {
	ctx := context.Background()
	o := check.Outcome{Inputs: []string{"hi", "weather?"}, Outputs: []string{"hello", "It is sunny in Oslo"},
		Tools: []string{"weather"}, Structured: json.RawMessage(`{"city":"Oslo","items":[{"n":2}]}`)}
	for _, tc := range []struct {
		ck   check.Check
		pass bool
	}{
		{check.Check{Type: check.Contains, Value: "sunny"}, true},
		{check.Check{Type: check.Contains, Value: "hello"}, false}, // the final answer only
		{check.Check{Type: check.NotContains, Value: "rain"}, true},
		{check.Check{Type: check.Regex, Value: `Os\w+`}, true},
		{check.Check{Type: check.ToolCalled, Value: "weather"}, true},
		{check.Check{Type: check.ToolNotCalled, Value: "weather"}, false},
		{check.Check{Type: check.JSONValid}, true},
		{check.Check{Type: check.JSONPathEqual, Path: "items.0.n", Value: "2"}, true},
		{check.Check{Type: check.JSONPathEqual, Path: "missing", Value: "x"}, false},
	} {
		if r := check.Evaluate(ctx, tc.ck, o, nil); r.Pass != tc.pass {
			t.Errorf("%+v: %+v", tc.ck, r)
		}
	}
	var seen string
	judge := func(_ context.Context, transcript, criteria string) (bool, string, error) {
		seen = transcript
		return check.ParseVerdict("```json\n{\"pass\": true, \"reason\": \"polite\"}\n```")
	}
	if r := check.Evaluate(ctx, check.Check{Type: check.LLMJudge, Value: "is polite"}, o, judge); !r.Pass || r.Detail != "polite" ||
		!strings.Contains(seen, "weather?") || !strings.Contains(seen, "It is sunny") {
		t.Fatalf("judge: %+v %q", r, seen)
	}
	broken := func(context.Context, string, string) (bool, string, error) { return true, "", errors.New("down") }
	if r := check.Evaluate(ctx, check.Check{Type: check.LLMJudge, Value: "x"}, o, broken); r.Pass || !r.JudgeError() {
		t.Fatalf("a failing judge passed: %+v", r)
	}
	if _, _, err := check.ParseVerdict(`{"reason":"no verdict"}`); err == nil {
		t.Fatal("a verdict without pass parsed")
	}
}
