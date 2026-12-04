package sqlite_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestAgentDurableLoopOnSQLStore(t *testing.T) {
	ctx := context.Background()
	st, err := log.NewSQL(openSessionDB(t), log.SQLite, "test")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := agent.New(agent.Config{Model: fm, Store: st, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "sql-agent", agent.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || calls.Load() != 1 {
		t.Fatalf("result %+v calls=%d", res, calls.Load())
	}
	restarted, err := agent.New(agent.Config{Model: fake.New(fake.Config{}), Store: st, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("SQL replay reran tool: %d", calls.Load())
	}
}
