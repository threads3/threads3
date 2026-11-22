package modeltest_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/modeltest"
	"github.com/threads3/threads3/schema"
)

var hello = &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}

func TestFakeAndFuncModelsKeepTheContract(t *testing.T) {
	modeltest.Stream(t, fake.Script(fake.Reply("hello")), hello)
	modeltest.Stream(t, fake.Script(fake.Call("weather", map[string]any{"city": "Oslo"})), hello)
	modeltest.Stream(t, model.FromFunc(model.Info{Provider: "local", Model: "echo"}, model.Capabilities{},
		func(context.Context, *model.Request) (*schema.Message, error) {
			return &schema.Message{Content: []schema.Block{{Type: schema.BlockText, Text: "echo"}}}, nil
		}), hello)
}

func TestCheckFindsViolations(t *testing.T) {
	msg := &schema.Message{Role: schema.RoleUser, StopReason: schema.StopEndTurn, Content: []schema.Block{
		{Type: schema.BlockText, Text: "final"},
		{Type: schema.BlockToolUse, ToolName: "x", Input: []byte(`[1]`)},
	}, Usage: &schema.Usage{OutputTokens: -1}}
	problems := modeltest.Check([]model.StreamEvent{{Type: model.EventTextDelta, Delta: "draft"}}, msg)
	for _, want := range []string{"role", "without call id", "not a JSON object", "streamed text", "want tool_use", "negative usage"} {
		found := false
		for _, p := range problems {
			found = found || strings.Contains(p, want)
		}
		if !found {
			t.Errorf("no problem mentions %q: %q", want, problems)
		}
	}
}
