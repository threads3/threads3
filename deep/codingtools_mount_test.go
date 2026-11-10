package deep_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

func TestMountedBackend(t *testing.T) {
	dir := cWS(t)
	mem := &coding.MemoryBackend{Namespace: func(c tool.Call) string { return c.TaskID }}
	tools := deep.CodingTools(coding.Mount{Prefix: "/task/", Backend: mem})
	do := func(task, name, input string) (string, bool) {
		t.Helper()
		for _, tt := range tools {
			if tt.Spec().Name != name {
				continue
			}
			if err := tool.Validate(tt.Spec(), json.RawMessage(input)); err != nil {
				t.Fatalf("%s input: %v", name, err)
			}
			r, err := tt.Execute(context.Background(), tool.Call{Workdir: dir, TaskID: task, Input: json.RawMessage(input)})
			if err != nil {
				t.Fatal(err)
			}
			var b strings.Builder
			for _, x := range r.Content {
				b.WriteString(x.Text)
			}
			return b.String(), r.IsError
		}
		t.Fatalf("no tool %s", name)
		return "", true
	}
	if !strings.Contains(tools[0].Spec().Description, "/task/") {
		t.Fatalf("description: %s", tools[0].Spec().Description)
	}
	if out, bad := do("a", "write_file", `{"path":"/task/notes/todo.md","content":"one\ntwo needle\n"}`); bad {
		t.Fatal(out)
	}
	if _, err := os.Stat(filepath.Join(dir, "task")); !os.IsNotExist(err) {
		t.Fatal("virtual write touched the workspace")
	}
	if out, _ := do("a", "read_file", `{"path":"/task/notes/todo.md"}`); !strings.Contains(out, "     2\ttwo needle") {
		t.Fatalf("read: %q", out)
	}
	if _, bad := do("b", "read_file", `{"path":"/task/notes/todo.md"}`); !bad {
		t.Fatal("another namespace read the file")
	}
	if out, bad := do("a", "edit_file", `{"path":"/task/notes/todo.md","old_string":"one","new_string":"uno"}`); bad || !strings.Contains(out, "1 replacement") {
		t.Fatalf("edit: %q", out)
	}
	if out, bad := do("a", "edit_file", `{"path":"/task/notes/todo.md","old_string":"zzz","new_string":"x"}`); !bad || !strings.Contains(out, "not found") {
		t.Fatalf("edit miss: %q", out)
	}
	do("a", "write_file", `{"path":"/task/top.txt","content":"x"}`)
	if out, _ := do("a", "list_dir", `{"path":"/task"}`); strings.TrimSpace(out) != "notes/\ntop.txt\t1" {
		t.Fatalf("list: %q", out)
	}
	if out, _ := do("a", "glob", `{"pattern":"**/*.md","path":"/task/"}`); strings.TrimSpace(out) != "/task/notes/todo.md" {
		t.Fatalf("glob: %q", out)
	}
	if out, _ := do("a", "grep", `{"pattern":"needle","path":"/task"}`); strings.TrimSpace(out) != "/task/notes/todo.md:2:two needle" {
		t.Fatalf("grep: %q", out)
	}
	// unmounted paths still reach the workspace
	if out, _ := do("a", "grep", `{"pattern":"needle"}`); !strings.Contains(out, "sub/deep.go:2") || strings.Contains(out, "/task/") {
		t.Fatalf("workspace grep: %q", out)
	}
	if _, bad := do("a", "read_file", `{"path":"/task"}`); !bad {
		t.Fatal("read of the mount root")
	}
	lr := tools[0].(tool.LocalRouter)
	if !lr.RunsLocally(json.RawMessage(`{"path":"/task/x"}`)) || lr.RunsLocally(json.RawMessage(`{"path":"x"}`)) {
		t.Fatal("RunsLocally")
	}
	if deep.CodingTools()[0].(tool.LocalRouter).RunsLocally(json.RawMessage(`{"path":"/task/x"}`)) {
		t.Fatal("no mounts must never run locally")
	}
}
