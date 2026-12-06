package code

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tool"
)

type sandboxedTool struct {
	tool.Tool
	spec sandbox.Spec
}

func (t sandboxedTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	cp := c
	if !asksOutsideSandbox(c.Input) {
		sp := t.spec
		cp.Sandbox = &sp
	}
	return t.Tool.Execute(ctx, cp)
}

func (t sandboxedTool) RunsLocally(input json.RawMessage) bool {
	if r, ok := t.Tool.(tool.LocalRouter); ok {
		return r.RunsLocally(input)
	}
	return false
}

func asksOutsideSandbox(input json.RawMessage) bool {
	var v struct {
		Outside bool `json:"outside_sandbox"`
	}
	return json.Unmarshal(input, &v) == nil && v.Outside
}

// sandboxedTools wraps exec-effect tools so the durable agent runtime supplies
// the workspace sandbox. A call explicitly classified outside_sandbox runs
// unsandboxed only after policy has allowed exactly that input.
func sandboxedTools(spec sandbox.Spec, tools ...tool.Tool) []tool.Tool {
	out := make([]tool.Tool, 0, len(tools))
	for _, t := range tools {
		if t.Spec().Effect == tool.EffectExec {
			out = append(out, sandboxedTool{Tool: t, spec: spec})
		} else {
			out = append(out, t)
		}
	}
	return out
}
