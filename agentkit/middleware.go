package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Middleware is a named unit that takes part in the agent loop through
// the optional hook interfaces below (LangChain's AgentMiddleware): a
// type implements only the hooks it needs, checked at New.
//
//   - BeforeAgentHook / AfterAgentHook: once per input, in order / reversed.
//   - BeforeModelHook / AfterModelHook: around every model call, in order /
//     reversed. Each hook is its own checkpointed graph node, so its state
//     writes are durable and a jump is a graph edge.
//   - WrapModelCallHook / WrapToolCallHook: around the call, nested (the
//     first middleware is the outermost).
//   - ToolProvider, PromptProvider, ChannelProvider: a capability unit's
//     tools, system-prompt section and state channels (state_schema).
type Middleware interface{ Name() string }

// BeforeAgentHook runs once per input, before the first model call.
type BeforeAgentHook interface {
	BeforeAgent(ctx context.Context, c *Context) error
}

// BeforeModelHook runs before every model call.
type BeforeModelHook interface {
	BeforeModel(ctx context.Context, c *Context) error
}

// AfterModelHook runs after every model reply (the reply is the last
// message of c.Messages()).
type AfterModelHook interface {
	AfterModel(ctx context.Context, c *Context) error
}

// AfterAgentHook runs once when the loop ends.
type AfterAgentHook interface {
	AfterAgent(ctx context.Context, c *Context) error
}

// ModelHandler calls the model (or the next wrapper).
type ModelHandler func(ctx context.Context, req *ModelRequest) (*ModelResponse, error)

// WrapModelCallHook wraps the model call: retry, fallback, caching,
// request rewriting (copy the request: r := *req; r.Model = m).
type WrapModelCallHook interface {
	WrapModelCall(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error)
}

// WrapModelCalls wraps call in the wrap_model_call hooks of mws (the first
// middleware is the outermost; values listing their hooks take part only
// when wrap_model_call is listed) — for model calls outside an agent turn
// (workflow model nodes) that should see the same request / reply shaping.
func WrapModelCalls(mws []Middleware, call ModelHandler) ModelHandler {
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := mws[i].(WrapModelCallHook)
		if !ok || !slices.Contains(HooksOf(mws[i]), "wrap_model_call") {
			continue
		}
		next := call
		call = func(ctx context.Context, r *ModelRequest) (*ModelResponse, error) {
			return w.WrapModelCall(ctx, r, next)
		}
	}
	return call
}

// ToolHandler executes the tool call (or the next wrapper).
type ToolHandler func(ctx context.Context, call *ToolCall) (tool.Result, error)

// WrapToolCallHook wraps one tool call: approval, retry, emulation.
// Returning a kernel.Interrupt error pauses the call for a human; it is
// re-run from the start when resumed (other calls are not re-run).
type WrapToolCallHook interface {
	WrapToolCall(ctx context.Context, call *ToolCall, next ToolHandler) (tool.Result, error)
}

// ToolProvider bundles tools with a middleware (offered with the agent's).
type ToolProvider interface{ Tools() []tool.Tool }

// PromptProvider appends a section to the system prompt per model call.
type PromptProvider interface{ SystemPrompt(s kernel.State) string }

// RuntimePromptProvider is PromptProvider with the call's context and
// Runtime (LangChain's @dynamic_prompt: per-invocation context such as the
// user, tenant or locale, and the long-term Store). A middleware having
// both uses this one.
type RuntimePromptProvider interface {
	SystemPromptFor(ctx context.Context, s kernel.State, rt *Runtime) string
}

// promptOf is mw's prompt section function (nil = none).
func promptOf(mw Middleware) func(context.Context, kernel.State, *Runtime) string {
	if p, ok := mw.(RuntimePromptProvider); ok {
		return p.SystemPromptFor
	}
	if p, ok := mw.(PromptProvider); ok {
		return func(_ context.Context, s kernel.State, _ *Runtime) string { return p.SystemPrompt(s) }
	}
	return nil
}

// ChannelProvider declares state channels the middleware reads and writes.
type ChannelProvider interface{ Channels() []kernel.ChannelDef }

// Jump is a control-flow target for Context.JumpTo.
type Jump string

const (
	// JumpEnd ends the loop (after_agent hooks still run).
	JumpEnd Jump = "end"
	// JumpModel calls the model again (from its before_model hooks).
	JumpModel Jump = "model"
	// JumpTools runs the pending tool calls.
	JumpTools Jump = "tools"
)

// Context is what a node-style hook sees: the state, a write buffer and
// a jump target.
type Context struct {
	// State is the snapshot the hook runs on.
	State kernel.State
	// Thread is the conversation thread id.
	Thread string
	// Runtime is the invocation's context, store and identity.
	Runtime *Runtime
	writes  []kernel.Write
	jump    Jump
}

// NewContext builds a hook context outside an agent (tests, contract
// suites, hosts driving hooks themselves).
func NewContext(s kernel.State, rt *Runtime) *Context {
	c := &Context{State: s, Runtime: rt}
	if rt != nil {
		c.Thread = rt.Thread
	}
	return c
}

// Messages is the conversation so far.
func (c *Context) Messages() []schema.Message { return Messages.Get(c.State) }

// Writes are the state writes the hook made so far.
func (c *Context) Writes() []kernel.Write { return slices.Clone(c.writes) }

// Jump is the jump the hook asked for ("" = none).
func (c *Context) Jump() Jump { return c.jump }

// Write adds state writes (e.g. Messages.Set(...), a middleware channel).
func (c *Context) Write(ws ...kernel.Write) { c.writes = append(c.writes, ws...) }

// JumpTo changes where the loop goes after this hook.
func (c *Context) JumpTo(j Jump) { c.jump = j }

// ModelRequest is one model call as wrappers see it.
type ModelRequest struct {
	Model          model.Model
	System         string
	Messages       []schema.Message
	Tools          []tool.Tool
	ToolChoice     string
	ResponseFormat *model.ResponseFormat
	Settings       ModelSettings
	// State is read-only context for the wrapper.
	State   kernel.State
	Runtime *Runtime
}

// ModelResponse is a model reply plus extra state writes (LangChain's
// ExtendedModelResponse).
type ModelResponse struct {
	Message *schema.Message
	Writes  []kernel.Write
	// Jump routes the loop after the reply is stored ("" = after_model
	// hooks, then tools or the end).
	Jump Jump
}

// ToolCall is one tool call as wrappers see it. A wrapper may change
// Input before calling next (e.g. an approved edit).
type ToolCall struct {
	ID    string
	Name  string
	Input json.RawMessage
	// Tool is nil for a tool the agent does not have.
	Tool    tool.Tool
	State   kernel.State
	Runtime *Runtime
}

// Func-style middleware (LangChain's @before_model etc. decorators).

type (
	beforeAgentFunc struct {
		name string
		fn   func(context.Context, *Context) error
	}
	beforeModelFunc beforeAgentFunc
	afterModelFunc  beforeAgentFunc
	afterAgentFunc  beforeAgentFunc
	wrapModelFunc   struct {
		name string
		fn   func(context.Context, *ModelRequest, ModelHandler) (*ModelResponse, error)
	}
	wrapToolFunc struct {
		name string
		fn   func(context.Context, *ToolCall, ToolHandler) (tool.Result, error)
	}
	promptFunc struct {
		name string
		fn   func(kernel.State) string
	}
	runtimePromptFunc struct {
		name string
		fn   func(context.Context, kernel.State, *Runtime) string
	}
)

func (m runtimePromptFunc) Name() string { return m.name }
func (m runtimePromptFunc) SystemPromptFor(ctx context.Context, s kernel.State, rt *Runtime) string {
	return m.fn(ctx, s, rt)
}

// DynamicPromptFor appends fn's text to the system prompt per model call;
// fn gets the call's context and Runtime (Context, Store, Thread).
func DynamicPromptFor(name string, fn func(ctx context.Context, s kernel.State, rt *Runtime) string) Middleware {
	return runtimePromptFunc{name, fn}
}

func (m beforeAgentFunc) Name() string { return m.name }
func (m beforeModelFunc) Name() string { return m.name }
func (m afterModelFunc) Name() string  { return m.name }
func (m afterAgentFunc) Name() string  { return m.name }
func (m wrapModelFunc) Name() string   { return m.name }
func (m wrapToolFunc) Name() string    { return m.name }
func (m promptFunc) Name() string      { return m.name }

func (m beforeAgentFunc) BeforeAgent(ctx context.Context, c *Context) error { return m.fn(ctx, c) }
func (m beforeModelFunc) BeforeModel(ctx context.Context, c *Context) error { return m.fn(ctx, c) }
func (m afterModelFunc) AfterModel(ctx context.Context, c *Context) error   { return m.fn(ctx, c) }
func (m afterAgentFunc) AfterAgent(ctx context.Context, c *Context) error   { return m.fn(ctx, c) }
func (m wrapModelFunc) WrapModelCall(ctx context.Context, r *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	return m.fn(ctx, r, next)
}
func (m wrapToolFunc) WrapToolCall(ctx context.Context, c *ToolCall, next ToolHandler) (tool.Result, error) {
	return m.fn(ctx, c, next)
}
func (m promptFunc) SystemPrompt(s kernel.State) string { return m.fn(s) }

// BeforeAgent is a one-hook middleware.
func BeforeAgent(name string, fn func(ctx context.Context, c *Context) error) Middleware {
	return beforeAgentFunc{name, fn}
}

// BeforeModel is a one-hook middleware.
func BeforeModel(name string, fn func(ctx context.Context, c *Context) error) Middleware {
	return beforeModelFunc{name, fn}
}

// AfterModel is a one-hook middleware.
func AfterModel(name string, fn func(ctx context.Context, c *Context) error) Middleware {
	return afterModelFunc{name, fn}
}

// AfterAgent is a one-hook middleware.
func AfterAgent(name string, fn func(ctx context.Context, c *Context) error) Middleware {
	return afterAgentFunc{name, fn}
}

// WrapModelCall is a one-hook middleware.
func WrapModelCall(name string, fn func(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error)) Middleware {
	return wrapModelFunc{name, fn}
}

// WrapToolCall is a one-hook middleware.
func WrapToolCall(name string, fn func(ctx context.Context, call *ToolCall, next ToolHandler) (tool.Result, error)) Middleware {
	return wrapToolFunc{name, fn}
}

// DynamicPrompt appends fn's text to the system prompt per model call.
func DynamicPrompt(name string, fn func(s kernel.State) string) Middleware {
	return promptFunc{name, fn}
}

// toolCtx lets tools read the state and write channels (LangChain tools
// returning Command(update=...)).
type toolCtxKey struct{}

type toolCtx struct {
	callID string
	state  kernel.State
	writes []kernel.Write
	end    bool
	denied bool
	mu     sync.Mutex
	calls  int
	nested func(ctx context.Context, name string, input json.RawMessage) (tool.Result, error)
}

// CurrentToolCall is the id of the tool call ctx runs in (ok = inside an
// agent tool), e.g. to key an approval request.
func CurrentToolCall(ctx context.Context) (string, bool) {
	tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx)
	if !ok || tc.callID == "" {
		return "", false
	}
	return tc.callID, true
}

// ErrOutsideTool: CallTool was called outside an agent tool.
var ErrOutsideTool = errors.New("agentkit: CallTool outside an agent tool")

// CallTool calls one of the agent's tools from inside a running tool (a
// script, a planner) as a nested call `<call>-j<n>`: through the whole
// wrap_tool_call chain — limits, guards, human-in-the-loop approvals —
// and journaled (kernel.Journal), so when an approval pauses the outer
// call and it runs again, the nested calls that already finished answer
// from the journal instead of running twice. Outside an agent tool it
// fails.
func CallTool(ctx context.Context, name string, input json.RawMessage) (tool.Result, error) {
	tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx)
	if !ok || tc.nested == nil {
		return tool.Result{}, ErrOutsideTool
	}
	return tc.nested(ctx, name, input)
}

// DenyTool marks the running tool call as refused (by policy, a guard, a
// reviewer) rather than failed; hosts see it as Commit.Denied (the engine
// records the call as denied). The result is still whatever the wrapper
// returns.
func DenyTool(ctx context.Context) {
	if tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx); ok {
		tc.denied = true
	}
}

// ToolState returns the agent state a tool runs on (ok = inside an agent).
func ToolState(ctx context.Context) (kernel.State, bool) {
	tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx)
	if !ok {
		return kernel.State{}, false
	}
	return tc.state, true
}

// StateContext gives code outside a tool call (a hook reading a file
// backend) the state ToolState returns; writes made under it are dropped.
func StateContext(ctx context.Context, s kernel.State) context.Context {
	return context.WithValue(ctx, toolCtxKey{}, &toolCtx{state: s})
}

// ToolWrites records state writes from inside a tool; they commit with the
// call's result.
func ToolWrites(ctx context.Context, ws ...kernel.Write) {
	if tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx); ok {
		tc.writes = append(tc.writes, ws...)
	}
}

// ToolEnd ends the loop after this tool call (return_direct).
func ToolEnd(ctx context.Context) {
	if tc, ok := ctx.Value(toolCtxKey{}).(*toolCtx); ok {
		tc.end = true
	}
}
