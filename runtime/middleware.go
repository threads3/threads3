package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Middleware extends the agent loop. A middleware implements any of
// ModelPreparer, ModelWrapper and ToolWrapper; Config.Middleware applies
// to every run, Config.DefinitionMiddleware adds per-definition ones.
//
// Ordering (like an onion): PrepareModel runs first to last; WrapModel /
// WrapTool nest — the first middleware is the outermost layer.
//
// Durability contract — what makes this safe under crash recovery:
//   - PrepareModel edits the request only (never persisted). It must be
//     derived from the request and history so a replay prepares the same
//     request (or an equally valid one).
//   - WrapModel / WrapTool results are persisted by the engine exactly
//     like unwrapped ones (the assistant message, the call result), so a
//     recovered run never re-runs a middleware for work already recorded.
//   - Tool input is never changed after policy and approval decided on it:
//     wrappers see the input, they cannot swap it.
type Middleware interface {
	Name() string
}

// ModelCall is one model call as middleware sees it.
type ModelCall struct {
	Scope, TaskID, RunID string
	// Turn is the 1-based model call of this run being prepared.
	Turn       int
	Definition agent.Definition
	// Request is the request about to be sent; PrepareModel may edit it.
	Request *model.Request
	// State is the run's middleware state (see State).
	State *State
	notes []MiddlewareNote
	// finish, when set by PrepareModel, ends the turn without a model call.
	finish *string
}

// Finish ends the run with text as the final answer instead of calling
// the model (LangChain's jump_to "end" from before_model): a cache hit, a
// guard, a budget stop. The answer is persisted like a model reply.
func (c *ModelCall) Finish(mw, text string) {
	c.finish = &text
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: "prepare_model", Note: "finished the run without a model call"})
}

// MiddlewareNote is one recorded middleware decision.
type MiddlewareNote struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"` // prepare_model | wrap_model | wrap_tool
	CallID     string `json:"call_id,omitempty"`
	Note       string `json:"note"`
}

// Note records a decision of mw on this model call.
func (c *ModelCall) Note(mw, note string) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: "prepare_model", Note: note})
}

// ModelNext sends the (possibly edited) request down the chain.
type ModelNext func(ctx context.Context, req *model.Request) (*schema.Message, error)

// ModelPreparer edits the request before each model call (dynamic
// prompts, tool selection, context editing).
type ModelPreparer interface {
	PrepareModel(ctx context.Context, c *ModelCall) error
}

// ModelWrapper wraps each model call (retry, caching, routing, guards).
type ModelWrapper interface {
	WrapModel(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error)
}

// ToolCall is one tool execution as middleware sees it.
type ToolCall struct {
	Scope, TaskID, RunID, CallID string
	Spec                         tool.Spec
	Input                        json.RawMessage
	Attempt                      int
	// Prior counts earlier calls of this run / task by tool name (the
	// current call excluded) — for limits.
	Prior CallCounts
	// State is the run's middleware state (see State).
	State *State
	notes *[]MiddlewareNote
}

// Note records a decision of mw on this tool call.
func (c *ToolCall) Note(mw, note string) {
	if c.notes != nil {
		*c.notes = append(*c.notes, MiddlewareNote{Middleware: mw, Hook: "wrap_tool", CallID: c.CallID, Note: note})
	}
}

// CallCounts counts earlier tool calls by name.
type CallCounts struct {
	Run  map[string]int
	Task map[string]int
}

// ToolNext executes the tool (or the next wrapper).
type ToolNext func(ctx context.Context) (tool.Result, error)

// ToolWrapper wraps each tool execution (retry, limits, caching,
// result shaping). Returning without calling next short-circuits.
type ToolWrapper interface {
	WrapTool(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error)
}

func (e *Engine) middlewareFor(def agent.Definition) []Middleware {
	out := append([]Middleware(nil), e.cfg.Middleware...)
	if e.cfg.DefinitionMiddleware != nil {
		out = append(out, e.cfg.DefinitionMiddleware(def)...)
	}
	return out
}

// prepareModel runs every ModelPreparer in order; a failing middleware is
// recorded and skipped (it never fails the run).
func (e *Engine) prepareModel(ctx context.Context, mws []Middleware, c *ModelCall) {
	for _, m := range mws {
		if p, ok := m.(ModelPreparer); ok {
			if err := p.PrepareModel(ctx, c); err != nil {
				c.notes = append(c.notes, MiddlewareNote{Middleware: m.Name(), Hook: "prepare_model", Note: "error: " + err.Error()})
			}
		}
	}
}

// wrapModel nests the ModelWrappers around call.
func wrapModel(mws []Middleware, c *ModelCall, call ModelNext) ModelNext {
	next := call
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := mws[i].(ModelWrapper)
		if !ok {
			continue
		}
		inner := next
		next = func(ctx context.Context, req *model.Request) (*schema.Message, error) {
			c.Request = req
			return w.WrapModel(ctx, c, inner)
		}
	}
	return next
}

// wrapTool nests the ToolWrappers around exec.
func wrapTool(mws []Middleware, c *ToolCall, exec ToolNext) ToolNext {
	next := exec
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := mws[i].(ToolWrapper)
		if !ok {
			continue
		}
		inner := next
		next = func(ctx context.Context) (tool.Result, error) { return w.WrapTool(ctx, c, inner) }
	}
	return next
}

func hasToolWrapper(mws []Middleware) bool {
	for _, m := range mws {
		if _, ok := m.(ToolWrapper); ok {
			return true
		}
	}
	return false
}

// callCounts counts the earlier calls of a run and of its task.
func (e *Engine) callCounts(ctx context.Context, scope, taskID, runID, callID string) CallCounts {
	cc := CallCounts{Run: map[string]int{}, Task: map[string]int{}}
	_ = e.readTx(ctx, func(tx store.Tx) error {
		runs := []string{runID}
		if taskID != "" {
			if rs, err := tx.Runs().ListByTask(ctx, scope, taskID); err == nil {
				runs = runs[:0]
				for _, r := range rs {
					runs = append(runs, r.ID)
				}
			}
		}
		for _, id := range runs {
			calls, err := tx.Calls().ListByRun(ctx, scope, id)
			if err != nil {
				continue
			}
			for _, c := range calls {
				if c.CallID == callID || c.Status == store.CallDenied {
					continue
				}
				cc.Task[c.Name]++
				if id == runID {
					cc.Run[c.Name]++
				}
			}
		}
		return nil
	})
	return cc
}

// recordMiddlewareNotes emits middleware.applied events (best effort).
func (e *Engine) recordMiddlewareNotes(scope, taskID, runID string, notes []MiddlewareNote) {
	for _, n := range notes {
		e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventMiddlewareApplied, Data: eventData(n)})
	}
}

// State is durable key/value state shared by a task's middleware
// (LangChain's state_schema): every Set is persisted as a
// middleware.state event, so it survives restarts and spans the runs of
// one conversation. Values are JSON; keys are namespaced by middleware.
type State struct {
	mu      sync.Mutex
	vals    map[string]json.RawMessage
	pending []stateWrite
}

type stateWrite struct {
	Middleware string          `json:"middleware"`
	Key        string          `json:"key"`
	Value      json.RawMessage `json:"value"`
}

func stateKey(mw, key string) string { return mw + "/" + key }

// Get decodes the value of mw's key into v; false when unset.
func (s *State) Get(mw, key string, v any) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	raw, ok := s.vals[stateKey(mw, key)]
	s.mu.Unlock()
	return ok && json.Unmarshal(raw, v) == nil
}

// Set stores v (JSON, ≤64 KiB) under mw's key; it is persisted when the
// hook returns.
func (s *State) Set(mw, key string, v any) error {
	if s == nil {
		return nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(raw) > 64<<10 {
		return fmt.Errorf("middleware state %s/%s exceeds 64 KiB", mw, key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.vals[stateKey(mw, key)] = raw
	s.pending = append(s.pending, stateWrite{Middleware: mw, Key: key, Value: raw})
	return nil
}

// loadState rebuilds a task's middleware state from its runs' events.
func (e *Engine) loadState(ctx context.Context, scope, taskID, runID string) *State {
	st := &State{vals: map[string]json.RawMessage{}}
	runs := []string{runID}
	if taskID != "" {
		_ = e.readTx(ctx, func(tx store.Tx) error {
			if rs, err := tx.Runs().ListByTask(ctx, scope, taskID); err == nil && len(rs) > 0 {
				runs = runs[:0]
				for _, r := range rs {
					runs = append(runs, r.ID)
				}
			}
			return nil
		})
	}
	for _, id := range runs {
		var after int64
		for {
			evs, err := e.store.ReadEvents(ctx, store.EventQuery{Scope: scope, RunID: id, AfterSeq: after, Limit: 500})
			if err != nil {
				break
			}
			for _, ev := range evs {
				after = ev.Seq
				if ev.Type == schema.EventMiddlewareState {
					var w stateWrite
					if json.Unmarshal(ev.Data, &w) == nil {
						st.vals[stateKey(w.Middleware, w.Key)] = w.Value
					}
				}
			}
			if len(evs) < 500 {
				break
			}
		}
	}
	return st
}

// flushState persists the pending writes as middleware.state events.
func (e *Engine) flushState(scope, taskID, runID string, st *State) {
	if st == nil {
		return
	}
	st.mu.Lock()
	ws := st.pending
	st.pending = nil
	st.mu.Unlock()
	for _, w := range ws {
		e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventMiddlewareState, Data: eventData(w)})
	}
}

func usesState(mws []Middleware) bool {
	for _, m := range mws {
		if _, ok := m.(StatefulMiddleware); ok {
			return true
		}
	}
	return false
}

// StatefulMiddleware marks middleware that reads or writes State (the
// engine only loads state for chains that contain one).
type StatefulMiddleware interface {
	UsesState()
}
