//go:build live

package e2b

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/tool"
)

// go test -tags live ./integrations/sandbox/e2b/ -run Live -v   (needs E2B_API_KEY; creates and kills one sandbox)
func TestLiveExecutor(t *testing.T) {
	key := os.Getenv("E2B_API_KEY")
	if key == "" {
		t.Skip("E2B_API_KEY not set")
	}
	x := New(Config{Client: &Client{APIKey: key}, Idle: time.Minute})
	defer x.Close()
	ctx := context.Background()
	call := func(name, input string) string {
		t.Helper()
		var events int
		r, err := x.Execute(ctx, "s", Environment, tool.Spec{Name: name}, tool.Call{TaskID: "live", CallID: "c-" + name, Input: json.RawMessage(input), Emit: func(string, any) { events++ }})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out := r.Content[0].Text
		t.Logf("%s %s → err=%v events=%d\n%s", name, input, r.IsError, events, out)
		return out
	}
	if out := call("bash", `{"command":"echo hi; echo oops >&2; uname -s; whoami; pwd; exit 3"}`); !strings.Contains(out, "hi") || !strings.Contains(out, "oops") || !strings.Contains(out, "Linux") || !strings.Contains(out, "/home/user/workspace") || !strings.Contains(out, "[exit code: 3]") {
		t.Fatal("bash")
	}
	call("write_file", `{"path":"src/a.go","content":"package a\n\nfunc A() int { return 1 }\n"}`)
	if out := call("read_file", `{"path":"src/a.go"}`); !strings.Contains(out, "     3\tfunc A() int { return 1 }") {
		t.Fatal("read_file")
	}
	if out := call("edit_file", `{"path":"src/a.go","old_string":"return 1","new_string":"return 2"}`); !strings.Contains(out, "edited src/a.go (1 replacement(s))") {
		t.Fatal("edit_file")
	}
	if out := call("read_file", `{"path":"src/missing.go"}`); !strings.Contains(out, "no such file") {
		t.Fatal("read missing")
	}
	if out := call("list_dir", `{"path":"."}`); !strings.Contains(out, "src/") {
		t.Fatal("list_dir")
	}
	if out := call("glob", `{"pattern":"**/*.go"}`); strings.TrimSpace(out) != "src/a.go" {
		t.Fatal("glob")
	}
	if out := call("grep", `{"pattern":"return \\d"}`); !strings.Contains(out, "src/a.go:3:func A() int { return 2 }") {
		t.Fatal("grep")
	}
	if out := call("bash", `{"command":"sleep 5","timeout":1}`); !strings.Contains(out, "[timed out after 1s]") {
		t.Fatal("timeout")
	}
	if out := call("bash", `{"command":"curl -sS -m 5 https://example.com >/dev/null && echo NET-OK || echo NET-BLOCKED"}`); !strings.Contains(out, "NET-BLOCKED") {
		t.Fatal("internet must be off for the plain e2b environment")
	}
	// another task gets a different sandbox
	r, _ := x.Execute(ctx, "s", Environment, tool.Spec{Name: "read_file"}, tool.Call{TaskID: "other", Input: json.RawMessage(`{"path":"src/a.go"}`)})
	if !strings.Contains(r.Content[0].Text, "no such file") || x.Live() != 2 {
		t.Fatalf("isolation: %q live=%d", r.Content[0].Text, x.Live())
	}
}
