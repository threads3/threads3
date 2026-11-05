package middleware

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// ——— ToolEmulator (wrap_tool_call, design 22 F7) ———

// ToolEmulator answers the listed tools with a model instead of running
// them (compare LangChain's LLMToolEmulator): for tests and demos where a
// tool must not touch the world. The answer is marked as emulated in a
// note; the call still goes through policy and approvals first.
type ToolEmulator struct {
	// Tools to emulate ("*" = every tool).
	Tools []string `json:"tools"`
	// Model answers (nil: the emulation fails the call with an error result).
	Model model.Model `json:"-"`
	// ModelName names the catalog model a host resolves into Model.
	ModelName string `json:"model,omitempty"`
}

const emulatorSystem = `You emulate a software tool for testing. Given the tool's name, description, input schema and the call's arguments, reply with only the tool's plausible output (no commentary, no code fences unless the tool would output them). Keep it short and consistent with the arguments.`

func (ToolEmulator) Name() string { return "tool_emulator" }

func (t ToolEmulator) emulates(name string) bool {
	return slices.Contains(t.Tools, "*") || slices.Contains(t.Tools, name)
}

func (t ToolEmulator) WrapToolCall(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
	if !t.emulates(c.Spec.Name) {
		return next(ctx)
	}
	if t.Model == nil {
		return tool.TextResult("tool emulator: no model configured", true), nil
	}
	prompt := fmt.Sprintf("Tool: %s\nDescription: %s\nInput schema: %s\nArguments: %s",
		c.Spec.Name, c.Spec.Description, strings.TrimSpace(string(c.Spec.InputSchema)), string(c.Input))
	tctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	st, err := t.Model.Stream(tctx, &model.Request{System: emulatorSystem, ToolChoice: "none", MaxOutputTokens: 1500,
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: prompt}}}}})
	if err != nil {
		return tool.TextResult("tool emulator: "+err.Error(), true), nil
	}
	msg, err := model.Collect(st, nil)
	if err != nil {
		return tool.TextResult("tool emulator: "+err.Error(), true), nil
	}
	var b strings.Builder
	for _, blk := range msg.Content {
		if blk.Type == schema.BlockText {
			b.WriteString(blk.Text)
		}
	}
	c.Note(t.Name(), "emulated "+c.Spec.Name+" (the tool did not run)")
	return tool.TextResult(b.String(), false), nil
}

// Requires: answering without running the tool needs answer_tool.
func (ToolEmulator) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermAnswerTool}
}

func (ToolEmulator) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseTool, After: []string{"tool_limit", "tool_retry"}}
}

var _ runtime.WrapToolCallHook = ToolEmulator{}
