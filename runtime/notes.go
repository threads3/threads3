package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Agent middleware is agentkit middleware (design 23): Config.AgentMiddleware
// for every run, DefinitionAgentMiddleware per definition, after the kernel
// capabilities. The engine records their notes as middleware.applied events
// and their chain as one middleware.chain event per run.

// MiddlewareNote is a middleware.applied event: a middleware decision on a
// run (notes streamed by agentkit.EmitNote).
type MiddlewareNote struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"`
	CallID     string `json:"call_id,omitempty"`
	Note       string `json:"note"`
	// OriginalInput is a tool input before a middleware rewrote it.
	OriginalInput json.RawMessage `json:"original_input,omitempty"`
	// Decision classifies the note for statistics.
	Decision string `json:"decision,omitempty"`
}

// Decision kinds of MiddlewareNote.
const (
	DecisionFinish       = "finish"
	DecisionCallTools    = "call_tools"
	DecisionRetry        = "retry"
	DecisionRouteModel   = "route_model"
	DecisionHistoryEdit  = "history_edit"
	DecisionRewriteInput = "rewrite_input"
	DecisionDenied       = "permission_denied"
	DecisionError        = "error"
	DecisionNote         = "note"
)

// ChainInfo describes a run's middleware chain (agentkit.DescribeChain).
type (
	ChainInfo  = agentkit.ChainInfo
	ChainEntry = agentkit.ChainEntry
)

// AgentResult is a finished run, as hosts' notification callbacks see it.
type AgentResult struct {
	Scope, TaskID, RunID string
	Definition           agent.Definition
	Status               string // succeeded | failed | cancelled
	Result               string
}

// HistoryMessage is a stored message with its sequence number.
type HistoryMessage struct {
	Seq     int64
	Message schema.Message
}

// mwState carries the engine's task-level state writes (tool state,
// js_eval's `state`) within an agent thread; they commit with the step as
// middleware.state events.
var mwState = kernel.NewReducedChannel("runtime_middleware_state", kernel.Append[StateWrite])

// errRunEnded stops a thread whose run the engine already finalized.
var errRunEnded = errors.New("runtime: the run already ended")

// errCancelRequested discards a step committed after a cancel request.
var errCancelRequested = errors.New("runtime: the run was cancelled")

func (e *Engine) recordMiddlewareNotes(scope, taskID, runID string, notes []MiddlewareNote) {
	for _, n := range notes {
		e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventMiddlewareApplied, Data: eventData(n)})
	}
}

// logLint logs each chain warning once per engine.
func (e *Engine) logLint(warnings []string) {
	for _, w := range warnings {
		if _, dup := e.linted.LoadOrStore(w, true); !dup {
			e.log.Warn(w)
		}
	}
}

// SetAgentMiddleware swaps the engine-wide agentkit middleware
// (Config.AgentMiddleware); runs already started keep theirs.
func (e *Engine) SetAgentMiddleware(mws []agentkit.Middleware) {
	e.mwMu.Lock()
	e.cfg.AgentMiddleware = append([]agentkit.Middleware(nil), mws...)
	e.mwMu.Unlock()
}

// agentMiddlewareFor is the host agentkit middleware of a definition's runs.
func (e *Engine) agentMiddlewareFor(def agent.Definition) []agentkit.Middleware {
	e.mwMu.RLock()
	out := append([]agentkit.Middleware(nil), e.cfg.AgentMiddleware...)
	e.mwMu.RUnlock()
	if e.cfg.DefinitionAgentMiddleware != nil {
		out = append(out, e.cfg.DefinitionAgentMiddleware(def)...)
	}
	return out
}

// toolFor resolves a tool from the engine registry or from the tools the
// definition's agentkit middleware bundle (agentkit.ToolProvider).
func (e *Engine) toolFor(def agent.Definition, name string) (tool.Tool, bool) {
	// a tool the definition lists is the registry's; otherwise a tool its
	// middleware bundles wins over a registry tool of the same name (deep's
	// task, file tools), so a harness never runs the engine's namesake
	caps, host, suppressed := e.capabilities(def)
	if slices.Contains(def.Tools, name) {
		if t, ok := e.tools.Get(name); ok {
			return t, true
		}
	}
	if suppressed[name] {
		return nil, false
	}
	if t, ok := bundled(append(caps, host...), name); ok {
		return t, true
	}
	return e.tools.Get(name)
}

// bundled finds a tool the middleware provides.
func bundled(mws []agentkit.Middleware, name string) (tool.Tool, bool) {
	for _, m := range mws {
		if tp, ok := m.(agentkit.ToolProvider); ok {
			for _, t := range tp.Tools() {
				if t.Spec().Name == name {
					return t, true
				}
			}
		}
	}
	return nil, false
}

type callIDKey struct{}

// withCallID tells tool hooks (hooks.Runner) the call they judge.
func withCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, callIDKey{}, id)
}

func onlyResults(m schema.Message) bool {
	return m.Role == schema.RoleUser && len(m.Content) > 0 &&
		!slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type != schema.BlockToolResult })
}

func hasToolUse(m *schema.Message) bool {
	return slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse })
}
