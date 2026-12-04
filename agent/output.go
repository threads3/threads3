package agent

import (
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ErrNoOutput means a structured-output result has no recorded answer yet.
var ErrNoOutput = errors.New("agent: no structured output")

type outputData struct {
	Value json.RawMessage `json:"value"`
}

var outputEntry = log.Register[outputData]("agent.output", func(d outputData) error {
	if len(d.Value) == 0 || !json.Valid(d.Value) {
		return errors.New("output is not JSON")
	}
	return nil
})

func outputToolSpec(o *OutputSpec) tool.Spec {
	name := o.Name
	if name == "" {
		name = OutputName
	}
	return tool.Spec{
		Name:        name,
		Version:     "1",
		Description: firstNonEmpty(o.Description, "Return the final structured answer. Call it once, alone, when the task is done."),
		InputSchema: append(json.RawMessage(nil), o.Schema...),
		Effect:      tool.EffectReadOnly,
		Idempotent:  true,
	}
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func outputInstruction(toolName string, native bool) string {
	if native {
		return "When you have the final answer, reply with it as a single JSON object matching the response schema, nothing else."
	}
	return "When you have the final answer, call the `" + toolName + "` tool with it, alone in that turn."
}

// JSONAnswer parses a text reply as one JSON object valid against schema.
func JSONAnswer(text string, schemaBytes json.RawMessage) (json.RawMessage, error) {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "```") {
		t = strings.TrimPrefix(strings.TrimPrefix(t, "```json"), "```")
		t = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(t), "```"))
	}
	if !strings.HasPrefix(t, "{") || !json.Valid([]byte(t)) {
		return nil, errors.New("not a JSON object")
	}
	if len(schemaBytes) > 0 {
		if err := tool.Validate(tool.Spec{Name: "answer", InputSchema: schemaBytes}, json.RawMessage(t)); err != nil {
			return nil, err
		}
	}
	dec := json.NewDecoder(strings.NewReader(t))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(canonicalJSONNumbers(v))
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), raw...), nil
}

func canonicalJSONNumbers(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for key, value := range v {
			v[key] = canonicalJSONNumbers(value)
		}
		return v
	case []any:
		for i, value := range v {
			v[i] = canonicalJSONNumbers(value)
		}
		return v
	case json.Number:
		text := v.String()
		if i := strings.IndexAny(text, "eE"); i >= 0 {
			exp, err := strconv.Atoi(text[i+1:])
			if err != nil || exp > 64 || exp < -64 {
				return v
			}
		}
		rat, ok := new(big.Rat).SetString(text)
		if !ok || !rat.IsInt() {
			return v
		}
		return json.Number(rat.Num().String())
	default:
		return v
	}
}

// Output decodes the latest structured answer recorded on the result's
// thread. ToolStrategy and ProviderStrategy both write the same output entry.
func Output[T any](r *Result) (T, error) {
	var out T
	if r == nil || len(r.Output) == 0 {
		return out, ErrNoOutput
	}
	if err := json.Unmarshal(r.Output, &out); err != nil {
		return out, err
	}
	return out, nil
}

func outputReminder(native bool, name string) schema.Message {
	what := "call the `" + name + "` tool with your final answer"
	if native {
		what = "reply with your final answer as one JSON object matching the response schema"
	}
	return schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText,
		Text: "Your last reply did not give the structured answer. Now " + what + "."}}}
}

func applyNativeOutput(req *model.Request, o *OutputSpec) {
	name := o.Name
	if name == "" {
		name = OutputName
	}
	req.Tools = nil
	req.ToolChoice = ""
	req.ResponseFormat = &model.ResponseFormat{Name: name, Schema: append(json.RawMessage(nil), o.Schema...)}
}
