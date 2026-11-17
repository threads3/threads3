package graph

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ModelCall answers one tool-free user turn with the reply's text (the
// executor's model call: retries, fallbacks and middleware are its own).
type ModelCall func(ctx context.Context, text string) (string, error)

// ModelNodeError is a model node failing on its own terms: a bad node
// (Config: the prompt does not render, the schema does not compile) or a
// reply that does not validate against the schema after the retry. A
// ModelCall error is returned as it is.
type ModelNodeError struct {
	Config bool
	Err    error
}

func (e *ModelNodeError) Error() string { return e.Err.Error() }
func (e *ModelNodeError) Unwrap() error { return e.Err }

// RunModel is a model node — the one implementation every executor (the
// engine, kernelgraph.Std) runs: the prompt rendered from state, one
// tool-free call; with a Schema the reply must be a JSON value validating
// against it (one more call carrying the validation error), the output is
// that value; without one, JSON text keeps its value and prose becomes a
// string.
func RunModel(ctx context.Context, n Node, state map[string]json.RawMessage, call ModelCall) (json.RawMessage, error) {
	prompt, err := RenderString(n.Prompt, state)
	if err != nil {
		return nil, &ModelNodeError{Config: true, Err: err}
	}
	if len(n.Schema) == 0 {
		text, err := call(ctx, prompt)
		if err != nil {
			return nil, err
		}
		return ModelOutput(text), nil
	}
	sch, err := compileSchema(n.Schema)
	if err != nil {
		return nil, &ModelNodeError{Config: true, Err: fmt.Errorf("node schema: %w", err)}
	}
	prompt += "\n\nRespond with a single JSON value that validates against this JSON Schema (no prose, no code fences):\n" + string(n.Schema)
	text, err := call(ctx, prompt)
	for attempt := 0; err == nil; attempt++ {
		v, verr := validateJSON(sch, text)
		if verr == nil {
			b, _ := json.Marshal(v)
			return b, nil
		}
		if attempt >= 1 {
			return nil, &ModelNodeError{Err: fmt.Errorf("model output failed schema validation: %w", verr)}
		}
		text, err = call(ctx, prompt+"\n\nThe previous output failed schema validation: "+verr.Error()+"\nRespond again with only the JSON value.")
	}
	return nil, err
}

var schemaCache sync.Map // raw schema -> *jsonschema.Schema

func compileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	key := string(raw)
	if v, ok := schemaCache.Load(key); ok {
		return v.(*jsonschema.Schema), nil
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	const url = "https://threads3.invalid/graph-node-schema.json"
	if err := c.AddResource(url, doc); err != nil {
		return nil, err
	}
	sch, err := c.Compile(url)
	if err != nil {
		return nil, err
	}
	actual, _ := schemaCache.LoadOrStore(key, sch)
	return actual.(*jsonschema.Schema), nil
}

func validateJSON(sch *jsonschema.Schema, text string) (any, error) {
	text = strings.TrimSpace(text)
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(text))
	if err != nil {
		return nil, fmt.Errorf("output is not valid JSON: %w", err)
	}
	if err := sch.Validate(doc); err != nil {
		return nil, err
	}
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		return nil, err
	}
	return v, nil
}
