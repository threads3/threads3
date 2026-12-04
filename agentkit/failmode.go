package agentkit

import (
	"context"
	"fmt"
	"time"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/tool"
)

// middlewareErr is a middleware's own failure (an error it returned or a
// panic), as opposed to an error passing through it from inner layers.
func middlewareErr(name, hook string, err error) error {
	return fmt.Errorf("agentkit: middleware %s %s: %w", name, hook, err)
}

// protect runs fn, turning a panic into an error.
func protect(fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			if _, ok := p.(interface{ DurablePause() }); ok {
				panic(p)
			}
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return fn()
}

func (a *Agent) byNameMW(name string) Middleware {
	for _, m := range a.cfg.mws {
		if m.Name() == name {
			return m
		}
	}
	return nil
}

// protectNode applies the middleware's fail mode to a node hook: a panic
// is an error; with FailOpen the error is noted and the hook's writes and
// jump are dropped.
func (a *Agent) protectNode(name, hook string, fn func(context.Context, *Context) error) func(context.Context, *Context) error {
	open := false
	if m := a.byNameMW(name); m != nil {
		open = failModeOf(m) == FailOpen
	}
	return func(ctx context.Context, c *Context) error {
		writes, jump := len(c.writes), c.jump
		start := time.Now()
		err := protect(func() error { return fn(ctx, c) })
		emitTiming(ctx, name, hook, time.Since(start))
		if err == nil || kernel.IsInterrupt(err) {
			return err
		}
		if open {
			c.writes, c.jump = c.writes[:writes], jump
			EmitNote(ctx, Note{Middleware: name, Hook: hook, Note: "error ignored (fail open): " + err.Error()})
			return nil
		}
		return middlewareErr(name, hook, err)
	}
}

// Timing is how long one hook of a middleware took itself (wrappers
// without the layers inside); streamed as {"hook_timing": Timing} when
// at least a millisecond.
type Timing struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"`
	MS         int64  `json:"ms"`
}

// TimingEvent is the custom stream payload emitted for slow hooks.
type TimingEvent struct {
	Timing Timing `json:"hook_timing"`
}

func emitTiming(ctx context.Context, name, hook string, d time.Duration) {
	if d >= time.Millisecond {
		Emit(ctx, TimingEvent{Timing: Timing{Middleware: name, Hook: hook, MS: d.Milliseconds()}})
	}
}

// protectedModel applies a middleware's fail mode to its wrap_model_call:
// errors from inner layers pass through untouched; its own failure fails
// the call (default), or with FailOpen is noted and the call proceeds as
// if the middleware were absent.
type protectedModel struct {
	mw Middleware
	w  WrapModelCallHook
}

func (p protectedModel) WrapModelCall(ctx context.Context, r *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	var innerResp *ModelResponse
	var innerErr error
	called := false
	var innerTook time.Duration
	guarded := func(ctx context.Context, rq *ModelRequest) (*ModelResponse, error) {
		called = true
		t0 := time.Now()
		innerResp, innerErr = next(ctx, rq)
		innerTook += time.Since(t0)
		return innerResp, innerErr
	}
	var resp *ModelResponse
	start := time.Now()
	err := protect(func() (e error) { resp, e = p.w.WrapModelCall(ctx, r, guarded); return })
	emitTiming(ctx, p.mw.Name(), hookWrapModel, time.Since(start)-innerTook)
	if err == nil || (called && err == innerErr) || kernel.IsInterrupt(err) {
		return resp, err
	}
	if failModeOf(p.mw) != FailOpen {
		return nil, middlewareErr(p.mw.Name(), hookWrapModel, err)
	}
	EmitNote(ctx, Note{Middleware: p.mw.Name(), Hook: hookWrapModel, Note: "error ignored (fail open): " + err.Error()})
	if called && innerErr == nil {
		return innerResp, nil
	}
	return next(ctx, r)
}

// protectedTool is protectedModel for wrap_tool_call.
type protectedTool struct {
	mw Middleware
	w  WrapToolCallHook
}

func (p protectedTool) WrapToolCall(ctx context.Context, c *ToolCall, next ToolHandler) (tool.Result, error) {
	var innerRes tool.Result
	var innerErr error
	called := false
	guarded := func(ctx context.Context, tc *ToolCall) (tool.Result, error) {
		called = true
		innerRes, innerErr = next(ctx, tc)
		return innerRes, innerErr
	}
	var res tool.Result
	err := protect(func() (e error) { res, e = p.w.WrapToolCall(ctx, c, guarded); return })
	if err == nil || (called && err == innerErr) || kernel.IsInterrupt(err) {
		return res, err
	}
	if failModeOf(p.mw) != FailOpen {
		// a failed guard withholds the call: an error result, never the tool
		return tool.TextResult(middlewareErr(p.mw.Name(), hookWrapTool, err).Error(), true), nil
	}
	EmitNote(ctx, Note{Middleware: p.mw.Name(), Hook: hookWrapTool, Note: "error ignored (fail open): " + err.Error()})
	if called {
		return innerRes, innerErr
	}
	return next(ctx, c)
}

// configured wraps a middleware with a placement and/or fail mode.
type configured struct {
	mw    Middleware
	place *Placement
	fail  *FailMode
}

// WithFailMode sets mw's fail mode (FailOpen: errors are noted and its
// effect skipped; FailClosed / FailDefault: errors fail the call).
func WithFailMode(mw Middleware, m FailMode) Middleware {
	if c, ok := mw.(*configured); ok {
		cp := *c
		cp.fail = &m
		return &cp
	}
	return &configured{mw: mw, fail: &m}
}

// WithPlacement sets mw's place in a Stack.
func WithPlacement(mw Middleware, p Placement) Middleware {
	if c, ok := mw.(*configured); ok {
		cp := *c
		cp.place = &p
		return &cp
	}
	return &configured{mw: mw, place: &p}
}

func (c *configured) Name() string       { return c.mw.Name() }
func (c *configured) Unwrap() Middleware { return c.mw }
func (c *configured) Hooks() []string    { return HooksOf(c.mw) }
func (c *configured) Placement() Placement {
	if c.place != nil {
		return *c.place
	}
	return placementOf(c.mw)
}
func (c *configured) FailMode() FailMode {
	if c.fail != nil {
		return *c.fail
	}
	return failModeOf(c.mw)
}
func (c *configured) BeforeAgent(ctx context.Context, hc *Context) error {
	return c.mw.(BeforeAgentHook).BeforeAgent(ctx, hc)
}
func (c *configured) BeforeModel(ctx context.Context, hc *Context) error {
	return c.mw.(BeforeModelHook).BeforeModel(ctx, hc)
}
func (c *configured) AfterModel(ctx context.Context, hc *Context) error {
	return c.mw.(AfterModelHook).AfterModel(ctx, hc)
}
func (c *configured) AfterAgent(ctx context.Context, hc *Context) error {
	return c.mw.(AfterAgentHook).AfterAgent(ctx, hc)
}
func (c *configured) WrapModelCall(ctx context.Context, r *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	return c.mw.(WrapModelCallHook).WrapModelCall(ctx, r, next)
}
func (c *configured) WrapToolCall(ctx context.Context, tc *ToolCall, next ToolHandler) (tool.Result, error) {
	return c.mw.(WrapToolCallHook).WrapToolCall(ctx, tc, next)
}
func (c *configured) Tools() []tool.Tool {
	if tp, ok := c.mw.(ToolProvider); ok {
		return tp.Tools()
	}
	return nil
}
func (c *configured) SystemPrompt(s kernel.State) string {
	if pp, ok := c.mw.(PromptProvider); ok {
		return pp.SystemPrompt(s)
	}
	return ""
}
func (c *configured) SystemPromptFor(ctx context.Context, s kernel.State, rt *Runtime) string {
	if p := promptOf(c.mw); p != nil {
		return p(ctx, s, rt)
	}
	return ""
}
func (c *configured) Channels() []kernel.ChannelDef {
	if cp, ok := c.mw.(ChannelProvider); ok {
		return cp.Channels()
	}
	return nil
}
