package middleware_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestToolEmulator(t *testing.T) {
	em := middleware.ToolEmulator{Tools: []string{"send_email"}, Model: fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "sent (id 42)"}}}},
	}})}
	ran := false
	next := func(context.Context) (tool.Result, error) { ran = true; return tool.TextResult("real", false), nil }
	c := &runtime.ToolCall{Spec: tool.Spec{Name: "send_email"}, Input: json.RawMessage(`{"to":"a@b.c"}`)}
	r, err := em.WrapToolCall(context.Background(), c, next)
	if err != nil || ran || r.IsError || r.Content[0].Text != "sent (id 42)" {
		t.Fatalf("emulated: %+v ran=%v err=%v", r, ran, err)
	}
	r, _ = em.WrapToolCall(context.Background(), &runtime.ToolCall{Spec: tool.Spec{Name: "read_file"}}, next)
	if !ran || r.Content[0].Text != "real" {
		t.Fatal("other tools must run")
	}
}
