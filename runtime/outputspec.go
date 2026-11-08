// Structured output: final-answer validation and the output spec schema.

package runtime

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// jsonAnswerValid returns the canonical JSON of a text reply that is a
// valid structured answer (a bare object, optionally in a ```json fence),
// nil otherwise.
func jsonAnswerValid(o *agent.OutputSpec, text string) json.RawMessage {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "```") {
		t = strings.TrimPrefix(strings.TrimPrefix(t, "```json"), "```")
		t = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(t), "```"))
	}
	if !strings.HasPrefix(t, "{") || !json.Valid([]byte(t)) {
		return nil
	}
	if validateOutput(o, json.RawMessage(t)) != nil {
		return nil
	}
	return canonJSON(json.RawMessage(t))
}

// validateOutput checks a final-answer call's input against the
// declared output schema; nil means the call may finalize the run.
func validateOutput(o *agent.OutputSpec, input json.RawMessage) error {
	spec := tool.Spec{Name: o.Name, InputSchema: o.Schema}
	if err := tool.Validate(spec, input); err != nil {
		msg := err.Error()
		if len(msg) > 2048 {
			msg = msg[:2048]
		}
		return schema.Errorf(schema.CodeInvalidInput, "%s", msg)
	}
	return nil
}

// canonJSON returns input re-encoded compactly (whitespace dropped,
// object key order preserved as written).
func canonJSON(input json.RawMessage) json.RawMessage {
	var v any
	if err := json.Unmarshal(input, &v); err != nil {
		return input
	}
	b, err := json.Marshal(v)
	if err != nil {
		return input
	}
	return b
}

var outputNameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// validateOutputSpecSchema compiles the declared schema and requires a
// top-level object (the final answer is always an object).
func validateOutputSpecSchema(o *agent.OutputSpec) error {
	var doc map[string]any
	if err := json.Unmarshal(o.Schema, &doc); err != nil {
		return schema.Errorf(schema.CodeInvalidInput, "output schema is not valid JSON: %v", err)
	}
	if t, _ := doc["type"].(string); t != "object" {
		return schema.Errorf(schema.CodeInvalidInput, "output schema must declare type \"object\"")
	}
	if err := tool.Validate(tool.Spec{Name: o.Name, InputSchema: o.Schema}, json.RawMessage(`{}`)); err != nil {
		if !strings.Contains(err.Error(), "schema") {
			return schema.Errorf(schema.CodeInvalidInput, "output schema does not compile: %v", err)
		}
	}
	return nil
}
