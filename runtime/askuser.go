package runtime

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/threads3/framework/tool"
)

// ask_user (Deep Agents' interrupt inside a tool call): the agent asks the
// person a question — optionally with choices — and the run waits. The
// question is always an approval request (any policy mode); the person
// answers by approving with the answer added to the arguments
// (Decision.Input {…, "answer": "…"}) or declines by rejecting (with an
// optional message). The tool then returns the answer.
const askUserName = "ask_user"

type askUserArgs struct {
	Question string   `json:"question"`
	Options  []string `json:"options,omitempty"`
	Answer   string   `json:"answer,omitempty"`
}

func askAnswered(input json.RawMessage) bool {
	var a askUserArgs
	return json.Unmarshal(input, &a) == nil && strings.TrimSpace(a.Answer) != ""
}

func (e *Engine) askUserTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: askUserName, Version: "1", Effect: tool.EffectReadOnly,
		Description: "Ask the user a question and wait for the answer — when you need a decision or information only they have. " +
			"Give options when the answer is a choice. Leave \"answer\" empty: the user fills it in.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"question":{"type":"string","description":"the question, self-contained"},
				"options":{"type":"array","items":{"type":"string"},"maxItems":10,"description":"suggested answers (the user may still write their own)"},
				"answer":{"type":"string","description":"filled in by the user, never by you"}
			},
			"required":["question"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a askUserArgs
		if err := json.Unmarshal(c.Input, &a); err != nil || strings.TrimSpace(a.Answer) == "" {
			return tool.TextResult("no answer was given", true), nil
		}
		return tool.TextResult("The user answered: "+strings.TrimSpace(a.Answer), false), nil
	})
}
