package remote

import (
	"context"
	"testing"

	"github.com/threads3/framework/runtime"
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

// An environment whose backend is not configured still claims that
// backend's tools, so the engine sends them to the router (Missing)
// instead of running them on the host — also when nothing else is
// configured to make Handles true.
func TestRouterUnconfiguredEnvironmentNeverRunsLocally(t *testing.T) {
	r := Router{Routes: []Route{{Prefix: "docker", Missing: "docker is off", Tools: []string{"bash", "read_file"}}}}
	if r.Handles("bash") {
		t.Fatal("nothing is configured: Handles is false for every environment")
	}
	for env, want := range map[string]bool{"docker": true, "docker:net": true, "laptop": false} {
		if got := r.HandlesIn(env, "bash"); got != want {
			t.Errorf("HandlesIn(%s, bash) = %v", env, got)
		}
	}
	if r.HandlesIn("docker", "web_fetch") {
		t.Fatal("a tool the backend would not run stays local")
	}
	var _ runtime.EnvRemoteExecutor = r
}
