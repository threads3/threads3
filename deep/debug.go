package deep

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
)

type debugMW struct {
	mu sync.Mutex
	w  io.Writer
}

func newDebugMW(w io.Writer) agent.Middleware {
	d := &debugMW{w: w}
	return agent.MiddlewareFuncs("debug", agent.MiddlewareOptions{WrapModel: d.wrapModel, WrapTool: d.wrapTool})
}

func (d *debugMW) logf(format string, args ...any) {
	if d.w == nil {
		return
	}
	d.mu.Lock()
	fmt.Fprintf(d.w, format+"\n", args...)
	d.mu.Unlock()
}

func (d *debugMW) wrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if rt := agent.RuntimeOf(ctx); rt != nil && rt.Model != "" {
			d.logf("model %s", rt.Model)
		}
		d.logf("model request: %d messages, %d tools", len(req.Messages), len(req.Tools))
		resp, err := next(ctx, req)
		if err != nil {
			d.logf("model error: %v", err)
		} else if resp != nil {
			d.logf("model response: %d blocks", len(resp.Message.Content))
		}
		return resp, err
	}
}

func (d *debugMW) wrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		d.logf("tool start: %s (%s)", call.Name, call.ID)
		out, err := next(c, call)
		if err != nil {
			d.logf("tool error: %s: %v", call.Name, err)
		} else {
			d.logf("tool result: %s (error=%v)", call.Name, out.Result.IsError)
		}
		return out, err
	}
}
