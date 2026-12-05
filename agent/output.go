package agent

import (
	"bytes"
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
	if err := rejectDuplicateJSONKeys(t); err != nil {
		return nil, err
	}
	if len(schemaBytes) > 0 {
		if err := tool.Validate(tool.Spec{Name: "answer", InputSchema: schemaBytes}, json.RawMessage(t)); err != nil {
			return nil, err
		}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, []byte(canonicalJSONNumbers(t))); err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), compact.Bytes()...), nil
}

func rejectDuplicateJSONKeys(text string) error {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	return rejectDuplicateJSONValue(dec)
}

func rejectDuplicateJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]bool{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name := key.(string)
			if seen[name] {
				return errors.New("duplicate object key " + strconv.Quote(name))
			}
			seen[name] = true
			if err := rejectDuplicateJSONValue(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	case json.Delim('['):
		for dec.More() {
			if err := rejectDuplicateJSONValue(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	default:
		return nil
	}
}

func canonicalJSONNumbers(text string) string {
	var out strings.Builder
	for i := 0; i < len(text); {
		c := text[i]
		if c == '"' {
			start := i
			i++
			for i < len(text) {
				if text[i] == '\\' {
					i += 2
					continue
				}
				if text[i] == '"' {
					i++
					break
				}
				i++
			}
			out.WriteString(text[start:i])
			continue
		}
		if c == '-' || c >= '0' && c <= '9' {
			start := i
			i++
			for i < len(text) && strings.ContainsRune("0123456789+-.eE", rune(text[i])) {
				i++
			}
			out.WriteString(canonicalJSONNumber(text[start:i]))
			continue
		}
		out.WriteByte(c)
		i++
	}
	return out.String()
}

func canonicalJSONNumber(text string) string {
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		exp, err := strconv.Atoi(text[i+1:])
		if err != nil || exp > 64 || exp < -64 {
			return text
		}
	}
	rat, ok := new(big.Rat).SetString(text)
	if !ok || !rat.IsInt() {
		return text
	}
	return rat.Num().String()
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
