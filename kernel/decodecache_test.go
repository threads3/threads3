package kernel

import (
	"encoding/json"
	"testing"
)

func TestAppendJSONArray(t *testing.T) {
	for _, tc := range []struct{ old, add, want string }{
		{`[1,2]`, `[3]`, `[1,2,3]`},
		{`[1, 2] `, `[3,4]`, `[1, 2,3,4]`}, // whitespace as PostgreSQL jsonb returns it
		{`[]`, `[3]`, `[3]`},
		{`[ ]`, `[3]`, `[3]`},
		{`[1]`, `[]`, `[1]`},
	} {
		got, ok := appendJSONArray(json.RawMessage(tc.old), json.RawMessage(tc.add))
		if !ok || string(got) != tc.want || !json.Valid(got) {
			t.Errorf("%s + %s = %s %v, want %s", tc.old, tc.add, got, ok, tc.want)
		}
	}
	for _, tc := range [][2]string{{`null`, `[1]`}, {`{"a":1}`, `[1]`}, {`[1]`, `{"a":1}`}} {
		if _, ok := appendJSONArray(json.RawMessage(tc[0]), json.RawMessage(tc[1])); ok {
			t.Errorf("%s + %s accepted", tc[0], tc[1])
		}
	}
	old := json.RawMessage(`[1,2]`)
	appendJSONArray(old, json.RawMessage(`[3]`))
	if string(old) != `[1,2]` {
		t.Fatalf("old changed: %s", old)
	}
}
