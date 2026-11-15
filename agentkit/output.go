package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Structured output (WithOutput / WithResponseSchema), LangChain's two
// strategies on one loop:
//
//   - ToolStrategy: the `respond` tool. Its input is validated against the
//     schema (an invalid call gets the error as its result and the model
//     tries again); several respond calls in one reply are refused the
//     same way.
//   - ProviderStrategy: a model whose Capabilities().StructuredOutput is
//     set and that is offered no other tool gets Request.ResponseFormat
//     instead of the tool (no extra tool round trip). A wrapper that swaps
//     in a model without the capability gets the tool back.
//
// Either way a text-only reply that is a valid answer (a bare JSON object,
// optionally in a ```json fence) is taken as the answer; a text-only reply
// that is not gets one request-only reminder per run, then the run ends
// without an answer (Output returns ErrNoOutput).

// outputNudge holds the id of the reply that got the reminder.
var outputNudge = kernel.NewChannel[string]("structured_output_nudge")

const outputMWName = "structured_output"

func (a *Agent) respondTool() tool.Tool {
	o := a.cfg.output
	return tool.Func(tool.Spec{Name: o.tool, Version: "1", Effect: tool.EffectReadOnly, InputSchema: o.schema,
		Description: "Return the final structured answer. Call it once, alone, when the task is done."},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			if s, ok := ToolState(ctx); ok && respondCalls(Messages.Shared(s), c.CallID, o.tool) > 1 {
				return tool.TextResult(fmt.Sprintf("error: call `%s` exactly once per reply with the whole answer", o.tool), true), nil
			}
			ToolWrites(ctx, StructuredResponse.Set(c.Input))
			ToolEnd(ctx)
			return tool.TextResult("answer recorded", false), nil
		})
}

// respondCalls counts the calls of name in the reply holding call id.
func respondCalls(msgs []schema.Message, id, name string) int {
	for i := len(msgs) - 1; i >= 0; i-- {
		if !slices.ContainsFunc(msgs[i].Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse && b.ToolCallID == id }) {
			continue
		}
		n := 0
		for _, b := range msgs[i].Content {
			if b.Type == schema.BlockToolUse && b.ToolName == name {
				n++
			}
		}
		return n
	}
	return 0
}

// native reports whether req is served by ProviderStrategy.
func (a *Agent) native(m model.Model, tools []tool.Tool) bool {
	o := a.cfg.output
	return o != nil && m != nil && m.Capabilities().StructuredOutput && len(tools) == 1 && tools[0].Spec().Name == o.tool
}

func (a *Agent) outputInstruction(native bool) string {
	if native {
		return "When you have the final answer, reply with it as a single JSON object matching the response schema, nothing else."
	}
	return "When you have the final answer, call the `" + a.cfg.output.tool + "` tool with it (and nothing else in that turn)."
}

// prepareOutput applies ProviderStrategy and the pending reminder to a
// model request built from state.
func (a *Agent) prepareOutput(r *ModelRequest) {
	if a.cfg.output == nil {
		return
	}
	if a.native(r.Model, r.Tools) {
		r.Tools, r.ToolChoice = nil, ""
		r.ResponseFormat = &model.ResponseFormat{Name: a.cfg.output.tool, Schema: a.cfg.output.schema}
	}
	if id, ok := outputNudge.Lookup(r.State); ok && len(r.Messages) > 0 && r.Messages[len(r.Messages)-1].ID == id {
		what := "call the `" + a.cfg.output.tool + "` tool with your final answer"
		if r.ResponseFormat != nil {
			what = "reply with your final answer as one JSON object matching the response schema"
		}
		r.Messages = append(r.Messages, schema.Message{ID: "structured-output-nudge", Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: "Your last reply did not give the structured answer. Now " + what + "."}}})
	}
}

// restoreOutputTool undoes ProviderStrategy on the provider request when
// a wrapper picked a model without structured output.
func (a *Agent) restoreOutputTool(r *ModelRequest, req *model.Request) {
	o := a.cfg.output
	if o == nil || req.ResponseFormat == nil || req.ResponseFormat.Name != o.tool || r.Model.Capabilities().StructuredOutput {
		return
	}
	req.ResponseFormat = nil
	if !slices.ContainsFunc(req.Tools, func(d model.ToolDef) bool { return d.Name == o.tool }) {
		sp := a.byName[o.tool].Spec()
		req.Tools = append(req.Tools, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: sp.InputSchema})
	}
}

// structuredOutput is the after_model hook taking text answers and
// sending the reminder (registered first, so it runs last).
type structuredOutput struct{ a *Agent }

func (structuredOutput) Name() string                  { return outputMWName }
func (structuredOutput) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{outputNudge} }

func (h structuredOutput) AfterModel(_ context.Context, c *Context) error {
	if c.Jump() != "" {
		return nil
	}
	msgs := Messages.Shared(c.State)
	if len(msgs) == 0 || msgs[len(msgs)-1].Role != schema.RoleAssistant {
		return nil
	}
	reply := msgs[len(msgs)-1]
	if slices.ContainsFunc(reply.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse }) || reply.StopReason == schema.StopMaxTokens {
		return nil
	}
	o := h.a.cfg.output
	if out, err := JSONAnswer(schema.Text(reply.Content), o.schema); err == nil {
		c.Write(StructuredResponse.Set(out))
		c.JumpTo(JumpEnd)
		return nil
	}
	if id, ok := outputNudge.Lookup(c.State); ok && nudgedThisRun(msgs, id) {
		return nil
	}
	c.Write(outputNudge.Set(reply.ID))
	c.JumpTo(JumpModel)
	return nil
}

// nudgedThisRun: the reminded reply id is a message of the current run.
func nudgedThisRun(msgs []schema.Message, id string) bool {
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m.ID == id {
			return true
		}
		if m.Role == schema.RoleUser && !slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult }) {
			return false
		}
	}
	return false
}

// JSONAnswer parses a text reply as a structured answer — a bare JSON
// object, optionally in a ```json fence — valid against schema (nil = any
// object), and returns it compactly re-encoded; the error says why the
// text is not one. The one parse of text answers (agentkit's structured
// output, the engine's output spec, deep's sub-agent response_schema).
func JSONAnswer(text string, schema json.RawMessage) (json.RawMessage, error) {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "```") {
		t = strings.TrimPrefix(strings.TrimPrefix(t, "```json"), "```")
		t = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(t), "```"))
	}
	if !strings.HasPrefix(t, "{") || !json.Valid([]byte(t)) {
		return nil, errors.New("not a JSON object")
	}
	if len(schema) > 0 {
		if err := tool.Validate(tool.Spec{Name: "answer", InputSchema: schema}, json.RawMessage(t)); err != nil {
			return nil, err
		}
	}
	var v any
	if err := json.Unmarshal([]byte(t), &v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}
