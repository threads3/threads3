package agent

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

// Handler observes agent execution. OnStart may return a derived context for
// exporter state; callbacks are read-only observers and errors/results are
// copies. Handlers must be fast and must not affect execution.
type Handler interface {
	OnStart(ctx context.Context, info RunInfo, input any) context.Context
	OnEnd(ctx context.Context, info RunInfo, output any)
	OnError(ctx context.Context, info RunInfo, err error)
	OnStream(ctx context.Context, info RunInfo, chunk any)
}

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

func (callbackRegistration) Name() string { return "callbacks" }

func (a *Agent) callbackStart(ctx context.Context, kind Kind, name, thread, step string, input any, attrs map[string]any) (context.Context, RunInfo) {
	info := RunInfo{Kind: kind, Name: name, Thread: thread, StepKey: step, Attrs: attrs}
	for _, h := range a.cfg.Callbacks.Handlers {
		if h == nil {
			continue
		}
		if next := h.OnStart(ctx, info, input); next != nil {
			ctx = next
		}
	}
	return ctx, info
}

func (a *Agent) callbackEnd(ctx context.Context, info RunInfo, output any) {
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			h.OnEnd(ctx, info, output)
		}
	}
}

func (a *Agent) callbackError(ctx context.Context, info RunInfo, err error) {
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			h.OnError(ctx, info, err)
		}
	}
}

func (a *Agent) callbackStream(ctx context.Context, info RunInfo, chunk any) {
	if info.Kind == "" {
		return
	}
	for _, h := range a.cfg.Callbacks.Handlers {
		if h != nil {
			h.OnStream(ctx, info, chunk)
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
type toolCallbackKey struct{}
