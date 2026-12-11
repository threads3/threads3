package agent

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ModelRequest is the request passed through WrapModel middleware.
type ModelRequest = model.Request

// ModelResponse is the complete model reply passed through WrapModel
// middleware. End forces the turn to end even when Message contains tool
// calls; normally it is derived from StopReason.
type ModelResponse struct {
	Message schema.Message `json:"message"`
	End     bool           `json:"end,omitempty"`
	Retry   bool           `json:"retry,omitempty"`
	// Entries are middleware-owned log entries committed in the same batch as
	// Message. They are memoized with the model step, like tool outcome entries.
	Entries []log.Entry `json:"entries,omitempty"`
}

// ToolCalls returns the tool uses requested by Message in block order.
func (r *ModelResponse) ToolCalls() []ToolCall {
	if r == nil {
		return nil
	}
	out := make([]ToolCall, 0, len(r.Message.Content))
	for _, b := range r.Message.Content {
		if b.Type != schema.BlockToolUse {
			continue
		}
		out = append(out, ToolCall{ID: b.ToolCallID, Name: b.ToolName, Input: append(json.RawMessage(nil), b.Input...)})
	}
	return out
}

// ToolCall is one model-requested tool invocation passed through WrapTool
// middleware.
type ToolCall struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
	// Tool is an optional middleware-resolved implementation. It is run-time
	// metadata, never memoized; resolution must be deterministic across replay.
	Tool tool.Tool `json:"-"`
	// Egress and BlockSensitiveURL are deterministic execution-policy
	// metadata middleware may install on a copy. They are never memoized.
	Egress               *tool.EgressPolicy `json:"-"`
	EgressSet            bool               `json:"-"`
	BlockSensitiveURL    bool               `json:"-"`
	BlockSensitiveURLSet bool               `json:"-"`
	// Sequence is the deterministic zero-based position of this call among
	// all tool calls declared by the durable thread. It makes approval keys
	// unique even when a provider reuses a call id in a later turn.
	Sequence int `json:"sequence,omitempty"`
}

// ModelHandler is the inner or wrapped model invocation.
type ModelHandler func(ctx context.Context, req *ModelRequest) (*ModelResponse, error)

// ToolOutcome is a tool result plus log entries that must commit atomically
// with it (for example middleware-owned state).
type ToolOutcome struct {
	Result  tool.Result
	Entries []log.Entry
	// EffectiveInput is the exact input that reached the tool execution
	// boundary after middleware rewrites. The runtime copies it onto the
	// durable tool_result when it differs from the model-requested input so
	// auditors do not attribute output to arguments that never executed.
	EffectiveInput json.RawMessage `json:",omitempty"`
	// ResultSource is copied to the tool_result's synthetic-source field when
	// middleware answers without executing the tool. Audit consumers use it to
	// distinguish operator-supplied results from real command or tool output.
	ResultSource string `json:",omitempty"`
}

// ToolHandler is the inner or wrapped tool invocation.
type ToolHandler func(c durable.Ctx, call *ToolCall) (ToolOutcome, error)

// ErrOutsideTool means WriteEntries was called outside the execution of an
// agent tool.
var ErrOutsideTool = errors.New("agent: WriteEntries outside a tool execution")

type entryWritesKey struct{}

type entryWrites struct {
	mu      sync.Mutex
	entries []log.Entry
}

// WriteEntries records log entries inside a tool execution. They are part of
// the tool's memoized durable outcome and commit atomically with its result.
func WriteEntries(ctx context.Context, entries ...log.Entry) error {
	w, ok := ctx.Value(entryWritesKey{}).(*entryWrites)
	if !ok {
		return ErrOutsideTool
	}
	cp := append([]log.Entry(nil), entries...)
	for i := range cp {
		cp[i].Data = append(json.RawMessage(nil), cp[i].Data...)
	}
	w.mu.Lock()
	w.entries = append(w.entries, cp...)
	w.mu.Unlock()
	return nil
}

// Runtime is the agent execution metadata available to middleware and tools.
// Entries and View are the branch snapshot for the model or tool step the
// context belongs to; they are empty outside one.
type Runtime struct {
	Agent   string
	Thread  string
	Workdir string
	Entries []log.Entry
	View    log.View
	// Store is the agent's configured long-term store (nil when absent).
	Store kv.Store
	// Model is the configured model name, when available.
	Model string
}

// RuntimeOf returns the runtime of an agent model/tool call, or nil outside
// one. The returned value is a snapshot owned by the caller.
func RuntimeOf(ctx context.Context) *Runtime {
	base, ok := ctx.Value(runtimeContextKey{}).(Runtime)
	if !ok {
		return nil
	}
	if branch, ok := ctx.Value(branchContextKey{}).(branchRuntime); ok {
		base.Entries = branch.entries
		base.View = branch.view
	}
	return &base
}

type branchRuntime struct {
	entries []log.Entry
	view    log.View
}

// modelStreamState tracks whether the current model invocation has already
// produced a stream event. The state lives in context because middleware
// wraps the model call from the outside and otherwise cannot distinguish a
// clean provider failure (safe to retry on another model) from a truncated
// partial response (unsafe to repeat: the user may already have seen deltas).
type modelStreamState struct{ started bool }

type modelStreamStateKey struct{}

func withModelStreamState(ctx context.Context) (context.Context, *modelStreamState) {
	state := &modelStreamState{}
	return context.WithValue(ctx, modelStreamStateKey{}, state), state
}

// ModelStreamStarted reports whether the current model invocation has already
// emitted at least one stream event. It is intended for middleware that
// retries or fails over model calls: once this returns true, retrying the
// same logical call with another model can duplicate user-visible output and
// is no longer transparent.
func ModelStreamStarted(ctx context.Context) bool {
	state, ok := ctx.Value(modelStreamStateKey{}).(*modelStreamState)
	return ok && state.started
}

// Middleware is the marker interface every agent middleware implements.
type Middleware interface {
	Name() string
}

// ModelWrapper wraps model invocations.
type ModelWrapper interface {
	WrapModel(next ModelHandler) ModelHandler
}

// ToolWrapper wraps tool invocations.
type ToolWrapper interface {
	WrapTool(next ToolHandler) ToolHandler
}

// InputProcessor transforms user input inside the durable input step,
// before it is committed. Implementations must be deterministic; any side
// effect must be idempotent because a torn commit can retry the step.
type InputProcessor interface {
	ProcessInput(context.Context, Input) (Input, error)
}

// ToolInvocation is a nested tool call made by another tool. IDs must be
// deterministic across replay.
type ToolInvocation struct {
	ID    string
	Name  string
	Input json.RawMessage
}

// CallTool invokes a registered agent tool through the middleware chain.
// It is available only while an agent tool executes. Nested outcomes are
// durable operations in the caller's scope; their middleware entries are
// committed with the calling tool's outcome.
func CallTool(ctx context.Context, inv ToolInvocation) (tool.Result, error) {
	caller, ok := ctx.Value(nestedToolCallerKey{}).(func(context.Context, ToolInvocation) (tool.Result, error))
	if !ok {
		return tool.Result{}, errors.New("agent: CallTool outside an agent tool execution")
	}
	return caller(ctx, inv)
}

type nestedToolCallerKey struct{}

// ToolProvider contributes tools to the agent.
type ToolProvider interface {
	Tools() []tool.Tool
}

// PromptContext is the branch state available while a model request is built.
// Entries is the branch path (root first); View is its model-visible
// projection. Middleware that keeps agent.State values reads them from Entries.
type PromptContext struct {
	Context context.Context
	Thread  string
	View    log.View
	Entries []log.Entry
}

// PromptProvider contributes a prompt section for the projected branch.
type PromptProvider interface {
	Prompt(PromptContext) string
}

type middleware struct {
	name   string
	model  func(ModelHandler) ModelHandler
	tool   func(ToolHandler) ToolHandler
	tools  func() []tool.Tool
	prompt func(PromptContext) string
}

func (m middleware) Name() string { return m.name }
func (m middleware) WrapModel(next ModelHandler) ModelHandler {
	if m.model == nil {
		return next
	}
	return m.model(next)
}
func (m middleware) WrapTool(next ToolHandler) ToolHandler {
	if m.tool == nil {
		return next
	}
	return m.tool(next)
}
func (m middleware) Tools() []tool.Tool {
	if m.tools == nil {
		return nil
	}
	return m.tools()
}
func (m middleware) Prompt(c PromptContext) string {
	if m.prompt == nil {
		return ""
	}
	return m.prompt(c)
}

// MiddlewareOptions are the optional pieces of one middleware.
type MiddlewareOptions struct {
	WrapModel func(ModelHandler) ModelHandler
	WrapTool  func(ToolHandler) ToolHandler
	Tools     func() []tool.Tool
	Prompt    func(PromptContext) string
}

// MiddlewareFuncs builds one middleware from optional functions.
func MiddlewareFuncs(name string, fns MiddlewareOptions) Middleware {
	return middleware{name: name, model: fns.WrapModel, tool: fns.WrapTool, tools: fns.Tools, prompt: fns.Prompt}
}

// Before adapts a simple pre-hook to both onion chains. fn runs before every
// model or tool invocation; a hook error aborts that invocation.
func Before(name string, fn func(context.Context) error) Middleware {
	return middleware{
		name: name,
		model: func(next ModelHandler) ModelHandler {
			return func(ctx context.Context, req *ModelRequest) (*ModelResponse, error) {
				if err := fn(ctx); err != nil {
					return nil, err
				}
				return next(ctx, req)
			}
		},
		tool: func(next ToolHandler) ToolHandler {
			return func(c durable.Ctx, call *ToolCall) (ToolOutcome, error) {
				if err := fn(c); err != nil {
					return ToolOutcome{}, err
				}
				return next(c, call)
			}
		},
	}
}

// After adapts a simple post-hook to both onion chains. fn runs after every
// model or tool invocation; an invocation error is preserved and otherwise a
// hook error becomes the invocation error.
func After(name string, fn func(context.Context) error) Middleware {
	return middleware{
		name: name,
		model: func(next ModelHandler) ModelHandler {
			return func(ctx context.Context, req *ModelRequest) (*ModelResponse, error) {
				resp, err := next(ctx, req)
				if herr := fn(ctx); err == nil && herr != nil {
					err = herr
				}
				return resp, err
			}
		},
		tool: func(next ToolHandler) ToolHandler {
			return func(c durable.Ctx, call *ToolCall) (ToolOutcome, error) {
				res, err := next(c, call)
				if herr := fn(c); err == nil && herr != nil {
					err = herr
				}
				return res, err
			}
		},
	}
}

type invocationContextKey struct{}

// WithContext attaches application invocation metadata to ctx. Unlike
// arbitrary context values it is part of the agent runtime contract and is
// available to memory/profile middleware through ContextAs.
func WithContext(ctx context.Context, v any) context.Context {
	return context.WithValue(ctx, invocationContextKey{}, v)
}

// ContextAs returns invocation metadata attached with WithContext as T.
func ContextAs[T any](ctx context.Context) (T, bool) {
	var zero T
	v, ok := ctx.Value(invocationContextKey{}).(T)
	if !ok {
		return zero, false
	}
	return v, true
}
