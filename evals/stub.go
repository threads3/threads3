package evals

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/tool"
)

// ToolStub computes a deterministic replacement response for one tool call.
type ToolStub func(ctx context.Context, input json.RawMessage) (any, error)

// StubTools returns agent middleware that replaces matching tool executions
// with stubs. Tools not present in stubs pass through unchanged. Stub values
// that are tool.Result are used verbatim; strings become text results and
// other values are JSON-encoded as text.
func StubTools(stubs map[string]ToolStub) agent.Middleware {
	cp := make(map[string]ToolStub, len(stubs))
	for name, stub := range stubs {
		cp[name] = stub
	}
	return stubMiddleware{stubs: cp}
}

type stubMiddleware struct{ stubs map[string]ToolStub }

func (stubMiddleware) Name() string { return "evals_stub_tools" }

func (m stubMiddleware) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		stub := m.stubs[call.Name]
		if stub == nil {
			return next(c, call)
		}
		v, err := stub(c, append(json.RawMessage(nil), call.Input...))
		if err != nil {
			return agent.ToolOutcome{Result: tool.TextResult("stub error: "+err.Error(), true)}, nil
		}
		switch v := v.(type) {
		case tool.Result:
			return agent.ToolOutcome{Result: v}, nil
		case string:
			return agent.ToolOutcome{Result: tool.TextResult(v, false)}, nil
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				return agent.ToolOutcome{Result: tool.TextResult("stub result encoding: "+err.Error(), true)}, nil
			}
			return agent.ToolOutcome{Result: tool.TextResult(string(raw), false)}, nil
		}
	}
}
