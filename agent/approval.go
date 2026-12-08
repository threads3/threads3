package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ApprovalPrompt is the durable prompt written for a required tool approval.
type ApprovalPrompt struct {
	Tool   string          `json:"tool"`
	CallID string          `json:"call_id"`
	Input  json.RawMessage `json:"input"`
}

// RequireApproval returns middleware that pauses matching tool calls in
// durable.Await for a boolean decision. No names means every tool. A false
// answer becomes an error tool result and the tool never runs.
func RequireApproval(names ...string) Middleware {
	match := func(name string) bool {
		return len(names) == 0 || slices.Contains(names, name)
	}
	return middleware{
		name: "approval",
		tool: func(next ToolHandler) ToolHandler {
			return func(c durable.Ctx, call *ToolCall) (ToolOutcome, error) {
				if !match(call.Name) {
					return next(c, call)
				}
				sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", call.ID, call.Sequence)))
				key := "agent/approval/" + hex.EncodeToString(sum[:16])
				approved, err := durable.Await[bool](c, key, ApprovalPrompt{Tool: call.Name, CallID: call.ID, Input: secretflow.RedactJSON(c, call.Input)})
				if err != nil {
					return ToolOutcome{}, err
				}
				if !approved {
					return ToolOutcome{Result: tool.Result{IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: "tool call rejected"}}}}, nil
				}
				return next(c, call)
			}
		},
	}
}
