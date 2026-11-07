package kernelgraph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Std is an Executor for model, tool and agent nodes without the engine,
// with the engine's node semantics:
//   - model: Prompt rendered from state, one tool-free call (Node.Model
//     picks Models[name], else Model); with a Schema the reply must be a
//     JSON value validating against it (one retry with the error fed
//     back); otherwise JSON text keeps its value and prose becomes a string.
//   - tool: Input rendered from state, validated against the tool schema,
//     executed with a stable idempotency key; an error result fails the
//     node (OnError / Retry apply).
//   - agent: Prompt rendered from state and sent to Agents[name] (an
//     agentkit or deep agent) on a child thread named after the node's
//     task, so a re-run continues the same conversation; the final text is
//     the output and the child's approval pauses surface on the workflow.
type Std struct {
	Model  model.Model
	Models map[string]model.Model
	Tools  []tool.Tool
	Agents map[string]*agentkit.Agent
}

var (
	_ Executor       = Std{}
	_ EffectReporter = Std{}
)

// ToolEffect reports a tool's declared effect (read-only tools are cacheable).
func (x Std) ToolEffect(name string) (tool.Effect, bool) {
	for _, t := range x.Tools {
		if s := t.Spec(); s.Name == name {
			return s.Effect, true
		}
	}
	return "", false
}

func (x Std) Execute(ctx context.Context, g graph.Graph, node string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	switch n.Kind {
	case graph.KindModel:
		return x.model(ctx, n, st)
	case graph.KindTool:
		return x.tool(ctx, node, n, st)
	case graph.KindAgent:
		return x.agent(ctx, node, n, st)
	}
	return nil, fmt.Errorf("kernelgraph.Std: unsupported node kind %s", n.Kind)
}

func (x Std) model(ctx context.Context, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	m := x.Model
	if n.Model != "" {
		if m = x.Models[n.Model]; m == nil {
			return nil, fmt.Errorf("model %s is not registered", n.Model)
		}
	}
	if m == nil {
		return nil, errors.New("kernelgraph.Std: no model")
	}
	prompt, err := graph.RenderString(n.Prompt, st)
	if err != nil {
		return nil, err
	}
	if len(n.Schema) > 0 {
		prompt += "\n\nRespond with a single JSON value that validates against this JSON Schema (no prose, no code fences):\n" + string(n.Schema)
	}
	call := func(text string) (string, error) {
		s, err := m.Stream(ctx, &model.Request{ToolChoice: "none", Messages: []schema.Message{agentkit.UserText(text)}})
		if err != nil {
			return "", err
		}
		msg, err := model.Collect(s, nil)
		if err != nil {
			return "", err
		}
		return agentkit.TextOf(*msg), nil
	}
	text, err := call(prompt)
	if err != nil {
		return nil, err
	}
	if len(n.Schema) == 0 {
		return jsonOrString(text), nil
	}
	spec := tool.Spec{Name: "node_output", InputSchema: n.Schema}
	for attempt := 0; ; attempt++ {
		trimmed := strings.TrimSpace(text)
		verr := errors.New("output is not valid JSON")
		if json.Valid([]byte(trimmed)) {
			verr = tool.Validate(spec, json.RawMessage(trimmed))
		}
		if verr == nil {
			return jsonOrString(trimmed), nil
		}
		if attempt >= 1 {
			return nil, fmt.Errorf("model output failed schema validation: %w", verr)
		}
		if text, err = call(prompt + "\n\nThe previous output failed schema validation: " + verr.Error() + "\nRespond again with only the JSON value."); err != nil {
			return nil, err
		}
	}
}

func (x Std) tool(ctx context.Context, node string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	var t tool.Tool
	for _, c := range x.Tools {
		if c.Spec().Name == n.Tool {
			t = c
		}
	}
	if t == nil {
		return nil, fmt.Errorf("unknown tool %q", n.Tool)
	}
	input, err := graph.RenderJSON(n.Input, st)
	if err != nil {
		return nil, err
	}
	if len(input) == 0 {
		input = json.RawMessage(`{}`)
	}
	if err := tool.Validate(t.Spec(), input); err != nil {
		return nil, fmt.Errorf("invalid input for %s: %w", n.Tool, err)
	}
	info, _ := kernel.Info(ctx)
	res, err := t.Execute(ctx, tool.Call{RunID: info.ThreadID, TaskID: info.ThreadID, CallID: node,
		AttemptID: fmt.Sprintf("%s#%d", info.TaskID, info.Attempt), IdempotencyKey: info.ThreadID + "/" + info.TaskID, Input: input})
	if err != nil {
		return nil, err
	}
	text := resultText(res)
	if res.IsError {
		return nil, fmt.Errorf("tool %s: %s", n.Tool, text)
	}
	return jsonOrString(text), nil
}

func (x Std) agent(ctx context.Context, node string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	a := x.Agents[n.Agent]
	if a == nil {
		return nil, fmt.Errorf("unknown agent %q", n.Agent)
	}
	prompt, err := graph.RenderString(n.Prompt, st)
	if err != nil {
		return nil, err
	}
	info, _ := kernel.Info(ctx)
	thread := info.ThreadID + "/" + info.TaskID + "/agent"
	for {
		snap, err := a.State(ctx, thread)
		var res *agentkit.Result
		switch {
		case errors.Is(err, kernel.ErrNoThread):
			res, err = a.Invoke(ctx, thread, agentkit.Prompt(prompt))
		case err != nil:
		case len(snap.Interrupts) > 0:
			res = &agentkit.Result{Interrupts: snap.Interrupts}
		case len(snap.Next) > 0:
			res, err = a.Invoke(ctx, thread, agentkit.Continue())
		default:
			res = &agentkit.Result{Messages: agentkit.Messages.Get(snap.State)}
		}
		if err != nil {
			return nil, err
		}
		if !res.Interrupted() {
			out, _ := json.Marshal(res.Text())
			return out, nil
		}
		pending := map[string]json.RawMessage{}
		for _, it := range res.Interrupts {
			pending[it.ID] = it.Value
		}
		answers, err := kernel.InterruptAs[map[string]json.RawMessage](ctx, Pause{Node: node, Graph: "agent:" + n.Agent, Nested: pending})
		if err != nil {
			return nil, err
		}
		fwd := map[string]any{}
		for id, v := range answers {
			if _, ok := pending[id]; ok {
				fwd[id] = v
			}
		}
		if len(fwd) > 0 {
			if _, err := a.Invoke(ctx, thread, agentkit.ResumeEach(fwd)); err != nil {
				return nil, err
			}
		}
	}
}

// jsonOrString keeps JSON text as its value, anything else as a string.
func jsonOrString(text string) json.RawMessage {
	trimmed := strings.TrimSpace(text)
	var v any
	if json.Unmarshal([]byte(trimmed), &v) == nil {
		b, _ := json.Marshal(v)
		return b
	}
	b, _ := json.Marshal(text)
	return b
}

func resultText(r tool.Result) string {
	var parts []string
	for _, b := range r.Content {
		if b.Type == schema.BlockText {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}
