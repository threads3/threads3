package agentkit

import (
	"context"
	"encoding/json"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/model"
)

// Runtime is what hooks, wrappers and tools may use besides the state
// (LangChain's Runtime): the invocation's context, the agent's long-term
// store and identity. Hooks get it as Context.Runtime / ModelRequest.Runtime
// / ToolCall.Runtime; any code under an agent call reads it with RuntimeOf.
type Runtime struct {
	// Context is the invocation's run-time context (WithContext), nil when
	// none. Not checkpointed: pass it again when resuming.
	Context any
	// Store is the long-term store (WithStore), nil when none.
	Store kvstore.Store
	// Thread is the conversation thread; Agent the agent's name.
	Thread string
	Agent  string
	// Models resolves a model by name for middleware that route a call
	// (WithModels); nil when the agent has no resolver.
	Models func(name string) (model.Model, bool)
}

// Emit streams a custom event (agentkit EventCustom), never persisted.
func (rt *Runtime) Emit(ctx context.Context, v any) { kernel.Emit(ctx, v) }

type agentKey struct{}

// RuntimeOf returns the runtime of the agent call ctx belongs to (nil
// outside one).
func RuntimeOf(ctx context.Context) *Runtime {
	krt, ok := kernel.GetRuntime(ctx)
	if !ok {
		return nil
	}
	rt := &Runtime{Context: krt.Context, Store: krt.Store, Thread: krt.Task.ThreadID}
	if name, ok := ctx.Value(agentKey{}).(string); ok {
		rt.Agent = name
	}
	return rt
}

// ContextAs returns the invocation's context as T (ok = set and of type T).
func ContextAs[T any](ctx context.Context) (T, bool) { return kernel.ContextAs[T](ctx) }

// InvokeOption tunes one Invoke / Stream / Batch call.
type InvokeOption func(*kernel.Config)

// WithContext passes the run-time context (LangChain's context=): user
// id, connections, flags — read by hooks and tools through Runtime.
func WithContext(v any) InvokeOption { return func(c *kernel.Config) { c.Context = v } }

func threadConfig(thread string, opts []InvokeOption) kernel.Config {
	cfg := kernel.Thread(thread)
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
}

// WithStore gives the agent a long-term store shared across threads
// (LangChain's store=): Runtime.Store.
func WithStore(s kvstore.Store) Option { return func(c *config) error { c.store = s; return nil } }

// ModelSettings are per-call model parameters; zero fields leave the
// provider's defaults.
type ModelSettings struct {
	MaxOutputTokens int
	Temperature     *float64
	TopP            *float64
	Stop            []string
	Thinking        *model.Thinking
	// Options are provider-specific, namespaced keys ("anthropic.metadata").
	Options map[string]json.RawMessage
}

// WithModelSettings sets the default model parameters of every call
// (a wrap_model_call middleware may change them per call).
func WithModelSettings(s ModelSettings) Option {
	return func(c *config) error { c.settings = s; return nil }
}
