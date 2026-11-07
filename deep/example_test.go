package deep_test

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
)

func Example() {
	// With a real model: a, err := deep.Open("anthropic:claude-sonnet-4-5", ...)
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{
			Type: schema.BlockToolUse, ToolCallID: "w", ToolName: "write_file",
			Input: json.RawMessage(`{"file_path":"/notes.md","content":"# Findings\n"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "Saved my findings to /notes.md."}}}},
	}})
	a, err := deep.New(m,
		deep.WithSystemPrompt("You are a research assistant."),
		deep.InMemory()) // default: durable SQLite threads in .threads3/deep.db
	if err != nil {
		panic(err)
	}
	defer a.Close()

	ctx := context.Background()
	res, _ := a.Invoke(ctx, "research-1", agentkit.Prompt("Research Go generics and keep notes"))
	fmt.Println(res.Text())
	fmt.Printf("%q\n", deep.Files.Get(res.State)["/notes.md"].Content)
	// Output:
	// Saved my findings to /notes.md.
	// "# Findings\n"
}
