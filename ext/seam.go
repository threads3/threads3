package ext

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel"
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

func threadOf(rt *agentkit.Runtime) string {
	if rt == nil {
		return ""
	}
	return rt.Thread
}

func (s *seam) WrapToolCall(ctx context.Context, call *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	ctx = context.WithValue(ctx, hostKey{}, s.h)
	if s.h.hasHandlers(EventToolBefore.name) {
		ev := ToolCallEvent{Thread: threadOf(call.Runtime), ID: call.ID, Name: call.Name, Input: slices.Clone(call.Input)}
		if err := Dispatch(ctx, s.h, EventToolBefore, &ev); err != nil {
			res := tool.TextResult("denied: "+err.Error(), true)
			if s.h.hasHandlers(EventToolAfter.name) {
				after := ToolResultEvent{Thread: ev.Thread, ID: call.ID, Name: call.Name, Input: ev.Input, Result: res, Denied: true}
				_ = Dispatch(ctx, s.h, EventToolAfter, &after)
			}
			return res, nil
		}
		if string(ev.Input) != string(call.Input) {
			c := *call
			c.Input = ev.Input
			call = &c
		}
	}
	if !s.h.hasHandlers(EventToolAfter.name) {
		return next(ctx, call)
	}
	start := time.Now()
	res, err := next(ctx, call)
	ev := ToolResultEvent{Thread: threadOf(call.Runtime), ID: call.ID, Name: call.Name, Input: slices.Clone(call.Input), Result: deepCopy(res), Duration: time.Since(start)}
	if err != nil {
		ev.Err = err.Error()
	}
	_ = Dispatch(ctx, s.h, EventToolAfter, &ev)
	return res, err
}

func (s *seam) WrapModelCall(ctx context.Context, req *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	ctx = context.WithValue(ctx, hostKey{}, s.h)
	if s.h.hasHandlers(EventModelBefore.name) {
		names := make([]string, len(req.Tools))
		for i, t := range req.Tools {
			names[i] = t.Spec().Name
		}
		ev := ModelCallEvent{Thread: threadOf(req.Runtime), System: req.System, Messages: len(req.Messages), Tools: slices.Clone(names)}
		if err := Dispatch(ctx, s.h, EventModelBefore, &ev); err != nil {
			return nil, err
		}
		if ev.System != req.System || !slices.Equal(ev.Tools, names) {
			r := *req
			r.System = ev.System
			r.Tools = slices.DeleteFunc(slices.Clone(req.Tools), func(t tool.Tool) bool { return !slices.Contains(ev.Tools, t.Spec().Name) })
			req = &r
		}
	}
	if !s.h.hasHandlers(EventModelAfter.name) {
		return next(ctx, req)
	}
	start := time.Now()
	resp, err := next(ctx, req)
	ev := ModelReplyEvent{Thread: threadOf(req.Runtime), Duration: time.Since(start)}
	if resp != nil && resp.Message != nil {
		msg := deepCopy(*resp.Message)
		ev.Message = &msg
	}
	if err != nil {
		ev.Err = err.Error()
	}
	_ = Dispatch(ctx, s.h, EventModelAfter, &ev)
	return resp, err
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

func (p promptMW) Name() string                     { return p.name }
func (p promptMW) SystemPrompt(kernel.State) string { return p.text }
