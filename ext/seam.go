package ext

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/tool"
)

const seamName = "ext.events"

type hostKey struct{}

// HostFrom returns the Host whose agent is running the current model or
// tool call (tools dispatch their extension's events through it).
func HostFrom(ctx context.Context) (*Host, bool) {
	h, ok := ctx.Value(hostKey{}).(*Host)
	return h, ok
}

// seam dispatches the built-in agent and capability events around every
// model and tool call. Handlers are looked up per call.
type seam struct{ h *Host }

func (s *seam) Name() string { return seamName }

func threadOf(ctx context.Context) string {
	if rt := agent.RuntimeOf(ctx); rt != nil {
		return rt.Thread
	}
	return ""
}

func (s *seam) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(ctx durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		ctx = ctx.WithValue(hostKey{}, s.h)
		if s.h.hasHandlers(EventToolBefore.name) {
			redacted := secretflow.RedactJSON(ctx, call.Input)
			ev := ToolCallEvent{Thread: threadOf(ctx), ID: call.ID, Name: call.Name, Input: redacted}
			if err := Dispatch(ctx, s.h, EventToolBefore, &ev); err != nil {
				res := tool.TextResult("denied: "+err.Error(), true)
				if s.h.hasHandlers(EventToolAfter.name) {
					after := ToolResultEvent{Thread: ev.Thread, ID: call.ID, Name: call.Name, Input: ev.Input, Result: res, Denied: true}
					_ = Dispatch(ctx, s.h, EventToolAfter, &after)
				}
				return agent.ToolOutcome{Result: res}, nil
			}
			if string(ev.Input) != string(redacted) {
				c := *call
				c.Input = ev.Input
				call = &c
			}
		}
		if !s.h.hasHandlers(EventToolAfter.name) {
			return next(ctx, call)
		}
		start := time.Now()
		out, err := next(ctx, call)
		ev := ToolResultEvent{Thread: threadOf(ctx), ID: call.ID, Name: call.Name, Input: secretflow.RedactJSON(ctx, call.Input), Result: deepCopy(out.Result), Duration: time.Since(start)}
		if err != nil {
			ev.Err = err.Error()
		}
		_ = Dispatch(ctx, s.h, EventToolAfter, &ev)
		return out, err
	}
}

func (s *seam) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		ctx = context.WithValue(ctx, hostKey{}, s.h)
		if s.h.hasHandlers(EventModelBefore.name) {
			names := make([]string, len(req.Tools))
			for i, t := range req.Tools {
				names[i] = t.Name
			}
			ev := ModelCallEvent{Thread: threadOf(ctx), System: req.System, Messages: len(req.Messages), Tools: slices.Clone(names)}
			if err := Dispatch(ctx, s.h, EventModelBefore, &ev); err != nil {
				return nil, err
			}
			if ev.System != req.System || !slices.Equal(ev.Tools, names) {
				r := *req
				r.System = ev.System
				r.Tools = slices.DeleteFunc(slices.Clone(req.Tools), func(t model.ToolDef) bool { return !slices.Contains(ev.Tools, t.Name) })
				req = &r
			}
		}
		if !s.h.hasHandlers(EventModelAfter.name) {
			return next(ctx, req)
		}
		start := time.Now()
		resp, err := next(ctx, req)
		ev := ModelReplyEvent{Thread: threadOf(ctx), Duration: time.Since(start)}
		if resp != nil {
			msg := deepCopy(resp.Message)
			ev.Message = &msg
		}
		if err != nil {
			ev.Err = err.Error()
		}
		_ = Dispatch(ctx, s.h, EventModelAfter, &ev)
		return resp, err
	}
}

// deepCopy gives observe-only handlers their own copy of a payload the
// agent keeps using (a handler redacting it must not edit the reply).
func deepCopy[T any](v T) T {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out T
	if json.Unmarshal(b, &out) != nil {
		return v
	}
	return out
}

type promptMW struct{ name, text string }

func (p promptMW) Name() string                      { return p.name }
func (p promptMW) Prompt(agent.PromptContext) string { return p.text }
