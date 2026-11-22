package tool

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

type fuzzIn struct {
	Name  string            `json:"name" desc:"a name"`
	Count int               `json:"count,omitempty"`
	Ratio *float64          `json:"ratio,omitempty"`
	Mode  string            `json:"mode,omitempty" enum:"fast,slow"`
	Tags  []string          `json:"tags,omitempty"`
	Meta  map[string]string `json:"meta,omitempty"`
	When  time.Time         `json:"when,omitzero"`
	Inner *struct {
		On  bool            `json:"on"`
		Raw json.RawMessage `json:"raw,omitempty"`
	} `json:"inner,omitempty"`
}

// A typed tool never panics on a model's arguments, and the schema it
// advertises agrees with its decoder: input the schema accepts decodes.
func FuzzTypedDecode(f *testing.F) {
	for _, s := range []string{`{"name":"a"}`, `{"name":"a","count":3,"mode":"fast","tags":["x"]}`, `{}`, ``, `null`,
		`{"name":"a","inner":{"on":true,"raw":[1,2]}}`, `{"name":"a","when":"2026-01-02T03:04:05Z"}`, `{"name":1}`, `{"name":"a","extra":1}`,
		`{"name":"a","count":1e400}`, `{"name":"a","count":1.5}`, `[`, `{"name":"","when":""}`} {
		f.Add(s)
	}
	called := false
	tl := Typed(Spec{Name: "fuzz", Version: "1"}, func(_ context.Context, _ Call, in fuzzIn) (Result, error) {
		called = true
		return TextResult("ok", false), nil
	})
	f.Fuzz(func(t *testing.T, input string) {
		called = false
		res, err := tl.Execute(context.Background(), Call{Input: json.RawMessage(input)})
		if err != nil {
			t.Fatalf("Execute(%q) failed: %v", input, err)
		}
		if res.IsError != !called {
			t.Fatalf("Execute(%q): IsError %v but fn called %v", input, res.IsError, called)
		}
		if strings.TrimSpace(input) == "" || !json.Valid([]byte(input)) {
			return
		}
		// time.Time's format is an annotation in JSON Schema, not checked
		if Validate(tl.Spec(), json.RawMessage(input)) == nil && res.IsError && !strings.Contains(res.Content[0].Text, "parsing time") {
			t.Fatalf("the schema accepts %q but decoding fails: %s", input, res.Content[0].Text)
		}
	})
}
