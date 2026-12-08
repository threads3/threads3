package contract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

type fakeScriptStep struct {
	Message *schema.Message `json:"message"`
}

func loadFake(t *testing.T) model.Model {
	t.Helper()
	raw, err := os.ReadFile("basic.fake.json")
	if err != nil {
		t.Fatal(err)
	}
	var scripted []fakeScriptStep
	if err := json.Unmarshal(raw, &scripted); err != nil {
		t.Fatal(err)
	}
	steps := make([]fake.Step, 0, len(scripted))
	for _, step := range scripted {
		steps = append(steps, fake.Step{Message: step.Message})
	}
	return fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: steps})
}

func compactBlock(b schema.Block) map[string]any {
	out := map[string]any{"type": string(b.Type)}
	if b.Text != "" {
		out["text"] = b.Text
	}
	if b.ToolCallID != "" {
		out["tool_call_id"] = b.ToolCallID
	}
	if b.ToolName != "" {
		out["tool_name"] = b.ToolName
	}
	if len(b.Input) != 0 {
		var input any
		_ = json.Unmarshal(b.Input, &input)
		out["input"] = input
	}
	if len(b.Content) != 0 {
		nested := make([]any, 0, len(b.Content))
		for _, child := range b.Content {
			nested = append(nested, compactBlock(child))
		}
		out["blocks"] = nested
	}
	return out
}

func compactEvent(ev agent.Event) map[string]any {
	switch ev.Kind {
	case agent.EventTextDelta, agent.EventToolCallDelta:
		out := map[string]any{"kind": string(ev.Kind), "delta": ev.Delta}
		if ev.ToolCallID != "" {
			out["tool_call_id"] = ev.ToolCallID
		}
		if ev.ToolName != "" {
			out["tool_name"] = ev.ToolName
		}
		if ev.Kind == agent.EventTextDelta && ev.Text != "" {
			out["text"] = ev.Text
		}
		return out
	case agent.EventToolStart, agent.EventToolResult:
		toolEvent := map[string]any{}
		if ev.Tool != nil {
			toolEvent["id"] = ev.Tool.ID
			toolEvent["name"] = ev.Tool.Name
			if len(ev.Tool.Input) != 0 {
				var input any
				_ = json.Unmarshal(ev.Tool.Input, &input)
				toolEvent["input"] = input
			}
			if ev.Tool.Output != "" {
				toolEvent["output"] = ev.Tool.Output
			}
		}
		return map[string]any{"kind": string(ev.Kind), "tool": toolEvent}
	case agent.EventMessage:
		blocks := make([]any, 0, len(ev.Message.Content))
		for _, b := range ev.Message.Content {
			blocks = append(blocks, compactBlock(b))
		}
		msg := map[string]any{"role": string(ev.Message.Role), "blocks": blocks}
		if ev.Message.StopReason != "" {
			msg["stop_reason"] = ev.Message.StopReason
		}
		return map[string]any{"kind": string(ev.Kind), "message": msg}
	case agent.EventResult:
		text := ""
		status := ""
		if ev.Result != nil {
			status = string(ev.Result.Status)
			if ev.Result.Message != nil {
				for _, b := range ev.Result.Message.Content {
					if b.Type == schema.BlockText {
						text += b.Text
					}
				}
			}
		}
		return map[string]any{"kind": string(ev.Kind), "status": status, "text": text}
	default:
		return map[string]any{"kind": string(ev.Kind)}
	}
}

func rankEvent(v map[string]any) int {
	kind, _ := v["kind"].(string)
	if kind == "message" {
		msg, _ := v["message"].(map[string]any)
		role, _ := msg["role"].(string)
		stop, _ := msg["stop_reason"].(string)
		first := map[string]any{}
		if blocks, _ := msg["blocks"].([]any); len(blocks) != 0 {
			first, _ = blocks[0].(map[string]any)
		}
		typ, _ := first["type"].(string)
		switch {
		case role == "user" && typ == "text":
			return 0
		case role == "assistant" && stop == "tool_use":
			return 2
		case role == "user" && typ == "tool_result":
			return 6
		case role == "assistant" && stop == "end_turn":
			return 8
		}
	}
	switch kind {
	case "tool_call_delta":
		if v["delta"] == "" {
			return 1
		}
		return 3
	case "tool_start":
		return 4
	case "tool_result":
		return 5
	case "text_delta":
		return 7
	case "result", "approval":
		return 9
	}
	return 50
}

func TestGoAPIContract(t *testing.T) {
	lookup := tool.Func(tool.Spec{
		Name:        "lookup",
		Version:     "contract",
		Description: "lookup a value",
		InputSchema: json.RawMessage(`{"type":"object"}`),
		Effect:      tool.EffectReadOnly,
		Idempotent:  true,
	}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "tool-answer"}}}, nil
	})
	a, err := agent.New(agent.Config{
		Name:  "contract",
		Model: loadFake(t),
		Tools: []tool.Tool{lookup},
		Store: log.NewMemory(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var events []map[string]any
	for ev, err := range a.Stream(context.Background(), "", agent.Prompt("hi")) {
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, compactEvent(ev))
	}
	sort.SliceStable(events, func(i, j int) bool { return rankEvent(events[i]) < rankEvent(events[j]) })
	raw, err := os.ReadFile("basic.events.json")
	if err != nil {
		t.Fatal(err)
	}
	var expected []any
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	got := make([]any, 0, len(events))
	for _, ev := range events {
		got = append(got, ev)
	}
	if !reflect.DeepEqual(got, expected) {
		gotJSON, _ := json.MarshalIndent(got, "", "  ")
		t.Fatalf("contract events differ:\n%s", gotJSON)
	}
}
