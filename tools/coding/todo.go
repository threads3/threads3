package coding

import (
	"context"
	"encoding/json"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// --- todo_write ---------------------------------------------------------------

// TodoItem is one plan entry.
type TodoItem struct {
	Content string `json:"content"`
	Status  string `json:"status"` // pending | in_progress | completed
}

type todoArgs struct {
	Todos []TodoItem `json:"todos"`
}

type todoWrite struct{}

// todoSchema is built once: Spec runs on every model call (requests,
// token estimates).
var todoSchema = json.RawMessage(`{
			"type":"object",
			"properties":{
				"todos":{
					"type":"array",
					"items":{
						"type":"object",
						"properties":{
							"content":{"type":"string"},
							"status":{"type":"string","enum":["pending","in_progress","completed"]}
						},
						"required":["content","status"],
						"additionalProperties":false
					}
				}
			},
			"required":["todos"],
			"additionalProperties":false
		}`)

func (todoWrite) Spec() tool.Spec {
	return tool.Spec{
		Name: "todo_write", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Update the run's plan. Emits a plan.updated event.",
		InputSchema: todoSchema,
	}
}

func (todoWrite) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a todoArgs
	if err := json.Unmarshal(c.Input, &a); err != nil {
		return errf("bad input: %v", err), nil
	}
	for _, item := range a.Todos {
		switch item.Status {
		case "pending", "in_progress", "completed":
		default:
			return errf("invalid status %q", item.Status), nil
		}
	}
	if c.Emit != nil {
		c.Emit(schema.EventPlanUpdated, map[string]any{"todos": a.Todos})
	}
	return text("plan updated"), nil
}
