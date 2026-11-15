package skills

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestToolOverFS(t *testing.T) {
	cat := LoadFS(fstest.MapFS{
		"deploy/SKILL.md":     {Data: []byte("---\nname: deploy\ndescription: deploy things\n---\nRun ./go.sh")},
		"deploy/go.sh":        {Data: []byte("echo helper")},
		"other/SKILL.md":      {Data: []byte("---\nname: other\n---\nx")},
		"other/secret/k.txt":  {Data: []byte("k")},
		"deploy/sub/note.txt": {Data: []byte("note")},
	})
	var events []LoadedEvent
	tl := Tool(func(context.Context, tool.Call) *Catalog { return cat })
	call := func(in string) tool.Result {
		t.Helper()
		res, err := tl.Execute(context.Background(), tool.Call{Input: json.RawMessage(in), Emit: func(typ string, v any) {
			if typ == schema.EventSkillLoaded {
				events = append(events, v.(LoadedEvent))
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := call(`{"name":"deploy"}`); res.IsError || !strings.Contains(schema.Text(res.Content), "Run ./go.sh") ||
		!strings.Contains(schema.Text(res.Content), "go.sh\n") || !strings.Contains(schema.Text(res.Content), "sub/note.txt") {
		t.Fatalf("body: %+v", res)
	}
	if res := call(`{"name":"deploy","resource":"go.sh"}`); res.IsError || schema.Text(res.Content) != "echo helper" {
		t.Fatalf("resource: %+v", res)
	}
	if res := call(`{"name":"deploy","resource":"../other/secret/k.txt"}`); !res.IsError {
		t.Fatalf("escape read: %+v", res)
	}
	if res := call(`{"name":"nope"}`); !res.IsError {
		t.Fatalf("unknown skill: %+v", res)
	}
	if len(events) != 2 || events[0].Name != "deploy" || events[0].SHA256 == "" {
		t.Fatalf("events: %+v", events)
	}
	if p := Prompt(cat); !strings.Contains(p, "- deploy — deploy things") || !strings.Contains(p, "- other — (no description)") {
		t.Fatalf("prompt: %q", p)
	}
	if Prompt(nil) != "" || Prompt(LoadFS(fstest.MapFS{})) != "" {
		t.Fatal("empty catalog prompt")
	}
}

func TestLoaded(t *testing.T) {
	use := func(id, in string) schema.Block {
		return schema.Block{Type: schema.BlockToolUse, ToolCallID: id, ToolName: ToolName, Input: json.RawMessage(in)}
	}
	res := func(id string, isErr bool) schema.Block {
		return schema.Block{Type: schema.BlockToolResult, ToolCallID: id, IsError: isErr}
	}
	msgs := []schema.Message{
		{Role: schema.RoleAssistant, Content: []schema.Block{use("a", `{"name":"x"}`), use("b", `{"name":"y"}`), use("c", `{"name":"z","resource":"f"}`)}},
		{Role: schema.RoleUser, Content: []schema.Block{res("a", false), res("b", true), res("c", false)}},
	}
	got := Loaded(msgs)
	if !got["x"] || got["y"] || got["z"] || len(got) != 1 {
		t.Fatalf("loaded: %v", got)
	}
}
