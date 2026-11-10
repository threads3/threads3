package runtime_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Providers (OpenAI-compatible proxies, fixed-id gateways) may reuse a
// message id across replies. Each reply is still its own message: none is
// dropped as "already stored", so every tool_use has its proposing
// message and the log stays provider-valid.
func TestRepeatedReplyIDsAreStoredAsNewMessages(t *testing.T) {
	reply := func(callID string) *schema.Message {
		return &schema.Message{ID: "same-id", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: callID, ToolName: "echo", Input: json.RawMessage(`{"text":"x"}`)}}}
	}
	final := &schema.Message{ID: "same-id", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: reply("c1")}, {Message: reply("c2")}, {Message: final}}})
	e := newEngine(t, testStore(t), fm, regWith(t, echoTool()))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if v.Result != "done" {
		t.Fatalf("result %q", v.Result)
	}
	view, _ := e.Get(context.Background(), ref.RunID)
	msgs := viewMessages(view)
	uses := 0
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse {
				uses++
			}
		}
	}
	if uses != 2 {
		t.Fatalf("stored tool_use blocks = %d, want 2: %+v", uses, msgs)
	}
	assertProtocolValid(t, msgs)
}
