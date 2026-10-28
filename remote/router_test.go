package remote

import (
	"context"
	"testing"

	"github.com/threads3/framework/tool"
)

type stubExec struct{ name string }

func (s stubExec) Handles(n string) bool { return n == "bash" }
func (s stubExec) Execute(context.Context, string, string, tool.Spec, tool.Call) (tool.Result, error) {
	return tool.TextResult(s.name, false), nil
}

func TestRouter(t *testing.T) {
	r := Router{Routes: []Route{{Prefix: "e2b", Exec: stubExec{"e2b"}}, {Prefix: "off", Missing: "off is not configured"}}, Default: stubExec{"hub"}}
	for env, want := range map[string]string{"e2b": "e2b", "e2b:net": "e2b", "laptop": "hub", "e2bx": "hub", "off": "capability_missing: off is not configured"} {
		res, _ := r.Execute(context.Background(), "s", env, tool.Spec{Name: "bash"}, tool.Call{})
		if res.Content[0].Text != want {
			t.Fatalf("%s: %q", env, res.Content[0].Text)
		}
	}
	if res, _ := r.Execute(context.Background(), "s", "e2b", tool.Spec{Name: "grep"}, tool.Call{}); !res.IsError {
		t.Fatal("a tool the backend does not handle must not run")
	}
	if !r.Handles("bash") || r.Handles("grep") {
		t.Fatal("handles")
	}
}
