package durable

import (
	"context"
	"encoding/json"
)

// Kind identifies the kind of durable work a callback describes.
type Kind string

const (
	KindAgent     Kind = "agent"
	KindModel     Kind = "model"
	KindTool      Kind = "tool"
	KindRetriever Kind = "retriever"
	KindStep      Kind = "step"
	KindFlowNode  Kind = "flow_node"
)

// RunInfo identifies one observed unit of work. Path is the delegation path
// for nested agents/workflows when known; StepKey is the durable operation
// key when the work is backed by one.
type RunInfo struct {
	Kind    Kind
	Name    string
	Thread  string
	Path    []string
	StepKey string
	Attrs   map[string]any
	Replay  bool
}

// Handler observes durable execution. OnStart may return a derived context
// for exporter state; callbacks are read-only observers and errors/results
// are copies. Handlers must be fast, safe for concurrent use and must not
// affect execution.
type Handler interface {
	OnStart(ctx context.Context, info RunInfo, input any) context.Context
	OnEnd(ctx context.Context, info RunInfo, output any)
	OnError(ctx context.Context, info RunInfo, err error)
	OnStream(ctx context.Context, info RunInfo, chunk any)
}

type callbackConfig struct {
	handlers []Handler
	thread   string
}

type callbackConfigKey struct{}

// WithCallbacks registers read-only execution observers for one durable Run.
func WithCallbacks(handlers ...Handler) RunOption {
	cp := append([]Handler(nil), handlers...)
	return RunOption{apply: func(c *runConfig) { c.callbacks = cp }}
}

func withCallbackConfig(ctx context.Context, cfg runConfig, thread string) context.Context {
	if len(cfg.callbacks) == 0 {
		return ctx
	}
	return context.WithValue(ctx, callbackConfigKey{}, callbackConfig{handlers: append([]Handler(nil), cfg.callbacks...), thread: thread})
}

func callbackCopy[T any](v T) T {
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out T
	if json.Unmarshal(raw, &out) != nil {
		return v
	}
	return out
}

func callbackSafely(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

func callbackHandlers(ctx context.Context) (callbackConfig, bool) {
	if ctx == nil {
		return callbackConfig{}, false
	}
	cfg, ok := ctx.Value(callbackConfigKey{}).(callbackConfig)
	return cfg, ok && len(cfg.handlers) != 0
}

func copyAttrs(attrs map[string]any) map[string]any {
	if attrs == nil {
		return nil
	}
	out := make(map[string]any, len(attrs))
	for k, v := range attrs {
		out[k] = v
	}
	return out
}

// CallbackStart starts one read-only observation using handlers registered
// with WithCallbacks. Framework layers use it for higher-level kinds such as
// flow nodes; most users register handlers rather than emitting events.
func CallbackStart(ctx context.Context, kind Kind, name, stepKey string, input any, attrs map[string]any) (context.Context, RunInfo) {
	cfg, ok := callbackHandlers(ctx)
	if !ok {
		return ctx, RunInfo{}
	}
	info := RunInfo{Kind: kind, Name: name, Thread: cfg.thread, StepKey: stepKey, Attrs: copyAttrs(attrs)}
	input = callbackCopy(input)
	for _, h := range cfg.handlers {
		if h == nil {
			continue
		}
		var next context.Context
		callbackSafely(func() { next = h.OnStart(ctx, info, input) })
		if next != nil {
			ctx = next
		}
	}
	return ctx, info
}

// CallbackEnd completes an observation started by CallbackStart.
func CallbackEnd(ctx context.Context, info RunInfo, output any) {
	cfg, ok := callbackHandlers(ctx)
	if !ok || info.Kind == "" {
		return
	}
	output = callbackCopy(output)
	for _, h := range cfg.handlers {
		if h != nil {
			callbackSafely(func() { h.OnEnd(ctx, info, output) })
		}
	}
}

// CallbackError completes an observation started by CallbackStart with err.
func CallbackError(ctx context.Context, info RunInfo, err error) {
	cfg, ok := callbackHandlers(ctx)
	if !ok || info.Kind == "" {
		return
	}
	for _, h := range cfg.handlers {
		if h != nil {
			callbackSafely(func() { h.OnError(ctx, info, err) })
		}
	}
}
