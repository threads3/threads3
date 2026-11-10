package tool

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestRenamed(t *testing.T) {
	type in struct {
		FilePath string `json:"file_path"`
	}
	base := Typed(Spec{Name: "read_file", Version: "1"}, func(_ context.Context, _ Call, a in) (Result, error) {
		return TextResult("got "+a.FilePath, false), nil
	})
	r := Renamed(base, "read", map[string]string{"file_path": "path"})
	sp := r.Spec()
	if sp.Name != "read" || !strings.Contains(string(sp.InputSchema), `"path"`) || strings.Contains(string(sp.InputSchema), "file_path") {
		t.Fatalf("spec: %s %s", sp.Name, sp.InputSchema)
	}
	res, err := r.Execute(context.Background(), Call{Input: json.RawMessage(`{"path":"a.md"}`)})
	if err != nil || res.Content[0].Text != "got a.md" {
		t.Fatalf("execute: %+v %v", res, err)
	}
	if err := Validate(sp, json.RawMessage(`{"path":"a.md"}`)); err != nil {
		t.Fatalf("renamed schema rejects its own args: %v", err)
	}
}
