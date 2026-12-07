package agent

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/durable"
)

// Kind identifies the kind of durable work a callback describes.
type Kind = durable.Kind

const (
	KindAgent     = durable.KindAgent
	KindModel     = durable.KindModel
	KindTool      = durable.KindTool
	KindRetriever = durable.KindRetriever
	KindStep      = durable.KindStep
	KindFlowNode  = durable.KindFlowNode
)

// RunInfo identifies one observed unit of work.
type RunInfo = durable.RunInfo

// Handler observes agent execution. Handlers are read-only observers and
// errors/results are copies; implementations must be safe for concurrent use.
type Handler = durable.Handler

// CallbacksConfig controls execution observers.
type CallbacksConfig struct {
	Handlers []Handler
	// ReplayEvents also delivers memoized replay observations. Durable replay
	// normally does not execute model/tool bodies, so no duplicate callbacks
	// are produced; this flag is reserved for observers of explicitly replayed
	// log projections.
	ReplayEvents bool
}

// WithCallbacks returns middleware-shaped registration for execution
// observers. New recognizes it, moves its handlers to Config.Callbacks, and
// removes it from the middleware chain.
func WithCallbacks(handlers ...Handler) Middleware {
	return callbackRegistration{handlers: append([]Handler(nil), handlers...)}
}

type callbackRegistration struct{ handlers []Handler }

type callbackPathKey struct{}

func (callbackRegistration) Name() string { return "callbacks" }

func callbackSafely(fn func()) {
	defer func() { _ = recover() }()
	fn()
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

func (a *Agent) callbackStart(ctx context.Context, kind Kind, name, thread, step string, input any, attrs map[string]any) (context.Context, RunInfo) {
	replay, _ := attrs["replay"].(bool)
	if replay && !a.cfg.Callbacks.ReplayEvents {
		return ctx, RunInfo{}
	}
	path, _ := ctx.Value(callbackPathKey{}).([]string)
	path = append([]string(nil), path...)
	if kind == KindAgent && name != "" {
		path = append(path, name)
	}
	info := RunInfo{Kind: kind, Name: name, Thread: thread, Path: path, StepKey: step, Attrs: copyAttrs(attrs), Replay: replay}
	for _, h := range a.cfg.Callbacks.Handlers {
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

func (a *Agent) callbackEnd(ctx context.Context, info RunInfo, output any) {
	if info.Kind == "" {
		return
	}
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			callbackSafely(func() { h.OnEnd(ctx, info, output) })
		}
	}
}

func (a *Agent) callbackError(ctx context.Context, info RunInfo, err error) {
	if info.Kind == "" {
		return
	}
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			callbackSafely(func() { h.OnError(ctx, info, err) })
		}
	}
}

func (a *Agent) callbackStream(ctx context.Context, info RunInfo, chunk any) {
	if info.Kind == "" {
		return
	}
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			callbackSafely(func() { h.OnStream(ctx, info, chunk) })
		}
	}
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

type modelCallbackKey struct{}
