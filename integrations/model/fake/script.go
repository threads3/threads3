package fake

import (
	"encoding/json"
	"fmt"
	"sync/atomic"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

var callSeq atomic.Int64

// DefaultCapabilities is the capability set used by Script so scripted
// agents can exercise tools, parallel calls, thinking, media and context
// management without extra boilerplate.
var DefaultCapabilities = model.Capabilities{
	Tools:         true,
	ParallelTools: true,
	Thinking:      true,
	Images:        true,
	Documents:     true,
	MaxContext:    200000,
	MaxOutput:     8192,
}

// Script builds a fake Model with DefaultCapabilities from steps:
//
//	m := fake.Script(
//		fake.Call("weather", map[string]any{"city": "Oslo"}),
//		fake.Reply("It is sunny in Oslo."),
//	)
func Script(steps ...Step) *Model {
	return New(Config{
		Capabilities: DefaultCapabilities,
		Steps:        steps,
	})
}

// Reply returns a Step that yields a plain-text final assistant message.
func Reply(text string) Step {
	return Step{Message: &schema.Message{
		Role:       schema.RoleAssistant,
		StopReason: schema.StopEndTurn,
		Content:    []schema.Block{{Type: schema.BlockText, Text: text}},
	}}
}

// Thinking returns a Step with a thinking block followed by reply text.
func Thinking(thought, reply string) Step {
	blocks := []schema.Block{{Type: schema.BlockThinking, Thinking: thought}}
	if reply != "" {
		blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: reply})
	}
	return Step{Message: &schema.Message{
		Role:       schema.RoleAssistant,
		StopReason: schema.StopEndTurn,
		Content:    blocks,
	}}
}

// ToolUse describes one tool invocation for Calls.
type ToolUse struct {
	// ID is optional; when empty a unique id ("call_<n>") is generated.
	ID   string
	Name string
	// Args may be nil ("{}"), a JSON string/[]byte/json.RawMessage, or any
	// Go value marshaled with encoding/json.
	Args any
}

// Call returns a Step that proposes a single tool call with an automatic
// call id. Args may be nil, a JSON string/[]byte/json.RawMessage, or any
// Go value (map, struct) marshaled to JSON.
func Call(name string, args any) Step {
	return Calls(ToolUse{Name: name, Args: args})
}

// CallID is like Call with an explicit tool call id.
func CallID(id, name string, args any) Step {
	return Calls(ToolUse{ID: id, Name: name, Args: args})
}

// Calls returns a Step that proposes one or more parallel tool calls.
func Calls(uses ...ToolUse) Step {
	blocks := make([]schema.Block, 0, len(uses))
	for _, u := range uses {
		cid := u.ID
		if cid == "" {
			cid = fmt.Sprintf("call_%d", callSeq.Add(1))
		}
		blocks = append(blocks, schema.Block{
			Type:       schema.BlockToolUse,
			ToolCallID: cid,
			ToolName:   u.Name,
			Input:      marshalArgs(u.Args),
		})
	}
	return Step{Message: &schema.Message{
		Role:       schema.RoleAssistant,
		StopReason: schema.StopToolUse,
		Content:    blocks,
	}}
}

// Error returns a Step that fails the stream with err.
func Error(err error) Step { return Step{Err: err} }

func marshalArgs(v any) json.RawMessage {
	switch x := v.(type) {
	case nil:
		return json.RawMessage(`{}`)
	case json.RawMessage:
		if len(x) == 0 {
			return json.RawMessage(`{}`)
		}
		return x
	case []byte:
		if len(x) == 0 {
			return json.RawMessage(`{}`)
		}
		return json.RawMessage(x)
	case string:
		if x == "" {
			return json.RawMessage(`{}`)
		}
		return json.RawMessage(x)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			panic(fmt.Sprintf("fake: marshal tool args: %v", err))
		}
		return b
	}
}
