package runtime

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Structured output on the agentkit loop (the engine's decision commit):
// the definition's final-answer tool, a valid call (or a valid JSON text
// answer) ends the run with the answer, a text-only end gets one
// request-only nudge (persisted as output.nudged) and fails output_invalid
// the second time; max_tokens without tool_use fails invalid_output.

// runEnd is how the agentkit thread ended for the engine (set by the
// output hook; absent = a normal text answer).
type runEnd struct {
	Output json.RawMessage  `json:"output,omitempty"`
	Error  *store.ErrorInfo `json:"error,omitempty"`
	Result string           `json:"result,omitempty"`
	// Finalized: the engine already ended the run (nothing to commit).
	Finalized bool `json:"finalized,omitempty"`
}

var (
	runEndChannel = kernel.NewChannel[runEnd]("engine_run_end")
	// outputNudged: the step that sends the nudge also commits the
	// output.nudged event (projectStep), so a rolled-back step leaves none
	outputNudged = kernel.NewChannel[string]("engine_output_nudged")
)

// outputTool is the synthetic final-answer tool (its valid calls never
// run: the output hook ends the run first).
type outputTool struct{ o *agent.OutputSpec }

func (t outputTool) Spec() tool.Spec {
	return tool.Spec{Name: t.o.Name, Version: "1", Effect: tool.EffectReadOnly, InputSchema: t.o.Schema,
		Description: "Call this exactly once with your final answer when you are done."}
}

func (t outputTool) Execute(_ context.Context, c tool.Call) (tool.Result, error) {
	if verr := validateOutput(t.o, c.Input); verr != nil {
		return outputInvalid(t.o.Name, verr), nil
	}
	return tool.TextResult("final answer recorded", false), nil
}

func outputInvalid(name string, verr error) tool.Result {
	return *errResult(schema.Errorf(schema.CodeInvalidInput, "%s input failed schema validation: %s", name, verr.Error()).Error())
}

type engineOutput struct {
	e   *Engine
	def agent.Definition
}

func (engineOutput) Name() string { return "engine_output" }
func (engineOutput) Channels() []kernel.ChannelDef {
	return []kernel.ChannelDef{runEndChannel, outputNudged}
}

func (h engineOutput) AfterModel(ctx context.Context, c *agentkit.Context) error {
	msgs := agentkit.Messages.Shared(c.State) // read only: the last reply
	if len(msgs) == 0 || msgs[len(msgs)-1].Role != schema.RoleAssistant {
		return nil
	}
	reply := msgs[len(msgs)-1]
	var text strings.Builder
	calls := 0
	o := h.def.Output
	for _, b := range reply.Content {
		switch b.Type {
		case schema.BlockText:
			text.WriteString(b.Text)
		case schema.BlockToolUse:
			calls++
			if o != nil && b.ToolName == o.Name && validateOutput(o, b.Input) == nil {
				out := canonJSON(b.Input)
				c.Write(runEndChannel.Set(runEnd{Output: out, Result: string(out)}))
				c.JumpTo(agentkit.JumpEnd)
				return nil
			}
		}
	}
	if calls > 0 {
		return nil
	}
	if reply.StopReason == schema.StopMaxTokens {
		c.Write(runEndChannel.Set(runEnd{Error: &store.ErrorInfo{Code: schema.CodeInvalidOutput, Message: "max_tokens without tool_use"}}))
		c.JumpTo(agentkit.JumpEnd)
		return nil
	}
	if o == nil {
		return nil
	}
	if out := jsonAnswerValid(o, text.String()); out != nil {
		c.Write(runEndChannel.Set(runEnd{Output: out, Result: string(out)}))
		c.JumpTo(agentkit.JumpEnd)
		return nil
	}
	ar, _ := kernel.ContextAs[agentRun](ctx)
	_, nudged := outputNudged.Lookup(c.State)
	if err := h.e.readTx(ctx, func(tx store.Tx) error {
		evs, err := tx.Events().List(ctx, store.EventQuery{Scope: ar.scope, RunID: ar.runID})
		for _, ev := range evs {
			nudged = nudged || ev.Type == schema.EventOutputNudged
		}
		return err
	}); err != nil {
		return err
	}
	if nudged {
		c.Write(runEndChannel.Set(runEnd{Result: text.String(),
			Error: &store.ErrorInfo{Code: schema.CodeOutputInvalid, Message: "model ended without calling the final-answer tool"}}))
		c.JumpTo(agentkit.JumpEnd)
		return nil
	}
	// one request-only nudge (engineModel adds it); only the fact is stored
	c.Write(outputNudged.Set(o.Name))
	c.JumpTo(agentkit.JumpModel)
	return nil
}
