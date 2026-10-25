// Package demo shares cookbook plumbing: fake-or-live model selection and
// scripted assistant-message helpers.
package demo

import (
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/schema"
)

// Model returns a scripted fake model unless live is set — then it resolves
// the provider the same way the CLI does (env keys; error when none).
func Model(live bool, steps ...fake.Step) model.Model {
	if !live {
		return fake.New(fake.Config{Steps: steps})
	}
	spec, err := presets.ResolveProvider(os.Getenv, "", "", "", "")
	if err != nil {
		fmt.Fprintln(os.Stderr, "live:", err)
		os.Exit(2)
	}
	return presets.BuildModel(spec)
}

var msgSeq atomic.Int64

// Text is a scripted assistant text message (stop end_turn). Messages get
// unique IDs: re-persisted records (e.g. a `task` call's progress writes)
// must not collide on the message/call unique keys.
func Text(s string) *schema.Message {
	return &schema.Message{ID: fmt.Sprintf("demo-%d", msgSeq.Add(1)),
		Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

// Call is a scripted assistant message that calls a tool.
func Call(id, tool, input string) *schema.Message {
	return &schema.Message{ID: fmt.Sprintf("demo-%d", msgSeq.Add(1)),
		Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: tool, Input: json.RawMessage(input)}}}
}
