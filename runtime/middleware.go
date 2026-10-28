package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Middleware extends the agent loop, with the hook names of LangChain's
// middleware. A middleware implements any of these hooks:
//
//	node-style (run at a point, in order):
//	  before_agent      BeforeAgentHook     once, before the run's first model call
//	  before_model      BeforeModelHook     before each model call (edit the request)
//	  after_model       AfterModelHook      after each model response (inspect/edit it)
//	  after_agent       AfterAgentHook      once, after the run finished
//	  before_tool_call  BeforeToolCallHook  guard: allow / ask / deny a proposed call
//	  after_tool_call   AfterToolCallHook   guard: rewrite / annotate a result
//	wrap-style (nest around the call):
//	  wrap_model_call   WrapModelCallHook   around the whole fallback/retry chain
//	  wrap_tool_call    WrapToolCallHook    around local and remote execution
//
// Order: before_* first to last, after_* last to first, wrap_* nested with
// the first middleware outermost. Config.Middleware applies to every run,
// Config.DefinitionMiddleware adds per-definition ones; the engine-wide
// Config.Hooks (shell hooks.json) and Config.DefinitionHooks are tool
// guards too and run with the before/after_tool_call hooks.
//
// Durability contract — what makes this safe under crash recovery:
//   - before_model edits the request only (never persisted). It must be
//     derived from the request and history so a replay prepares the same
//     request (or an equally valid one).
//   - after_model edits happen before the message is persisted; wrap_*
//     results are persisted exactly like unwrapped ones, so a recovered run
//     never re-runs a middleware for work already recorded.
//   - before_tool_call runs once, before policy and approval; its verdict
//     is reused on transaction retries and never re-run on recovery. It can
//     only tighten (ask/deny), and an approval cannot override its deny.
//   - Tool input is never changed after policy and approval decided on it:
//     wrap_tool_call sees the input, it cannot swap it.
type Middleware interface {
	Name() string
}

// ModelCall is one model call as middleware sees it.
type ModelCall struct {
	Scope, TaskID, RunID string
	// Turn is the 1-based model call of this run being prepared.
	Turn         int
	Definition   agent.Definition
	Model        model.Model
	Capabilities model.Capabilities
	// Request is the request about to be sent; before_model may edit it.
	Request *model.Request
	// State is the run's middleware state (see State).
	State *State
	notes []MiddlewareNote
	// finish, when set before the model call, ends the run without one.
	finish *string
	// retry, set by after_model, rejects the reply and asks the model again.
	retry *string
	hook  string // the hook running (for notes)
}

// maxModelRetries bounds Retry per model call.
const maxModelRetries = 2

// Retry, from after_model, rejects the reply (it is not persisted) and asks
// the model again with feedback — LangChain's jump_to "model". At most
// two retries per call; the last reply then stands.
func (c *ModelCall) Retry(mw, feedback string) {
	c.retry = &feedback
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "reply rejected, asked again: " + feedback})
}

// Finish ends the run with text as the final answer instead of calling
// the model (LangChain's jump_to "end" from before_model): a cache hit, a
// guard, a budget stop. The answer is persisted like a model reply.
func (c *ModelCall) Finish(mw, text string) {
	c.finish = &text
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "finished the run without a model call"})
}

// MiddlewareNote is one recorded middleware decision.
type MiddlewareNote struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"` // before_agent | before_model | after_model | wrap_model_call | wrap_tool_call | after_agent
	CallID     string `json:"call_id,omitempty"`
	Note       string `json:"note"`
}

// Note records a decision of mw on this model call.
func (c *ModelCall) Note(mw, note string) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: note})
}

// ModelNext sends the (possibly edited) request down the chain.
type ModelNext func(ctx context.Context, req *model.Request) (*schema.Message, error)

// MiddlewareTools lets a middleware bundle its own tools (Deep Agents
// style: a capability unit provides tools + system-prompt guidance +
// request/response hooks together, without requiring the caller to list
// those tool names on the agent definition).
type MiddlewareTools interface {
	Tools() []tool.Tool
}

// MiddlewarePrompt lets a middleware append capability instructions to
// the request's system prompt on every model call.
type MiddlewarePrompt interface {
	SystemPrompt(c *ModelCall) string
}

// BeforeAgentHook (before_agent) runs once per run, before its first
// model call; it may Finish the run.
type BeforeAgentHook interface {
	BeforeAgent(ctx context.Context, c *ModelCall) error
}

// BeforeModelHook (before_model) edits the request before each model call
// (dynamic prompts, tool selection, context editing); it may Finish.
type BeforeModelHook interface {
	BeforeModel(ctx context.Context, c *ModelCall) error
}

// AfterModelHook (after_model) sees each model response before it is
// persisted and may edit it (e.g. block or rewrite an answer).
type AfterModelHook interface {
	AfterModel(ctx context.Context, c *ModelCall, msg *schema.Message) error
}

// WrapModelCallHook (wrap_model_call) wraps each model call (retry,
// caching, routing, guards).
type WrapModelCallHook interface {
	WrapModelCall(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error)
}

// AgentResult is a finished run as after_agent sees it.
type AgentResult struct {
	Scope, TaskID, RunID string
	Definition           agent.Definition
	Status               string // succeeded | failed | cancelled
	Result               string
}

// AfterAgentHook (after_agent) runs once after a run finished (observe:
// notify, export, bill). It runs after the commit and never changes the run.
type AfterAgentHook interface {
	AfterAgent(ctx context.Context, r AgentResult) error
}

// BeforeToolCallHook (before_tool_call) is a guard on each proposed tool
// call, before policy and approval: allow, ask or deny (tighten only).
type BeforeToolCallHook interface {
	BeforeToolCall(ctx context.Context, c *ToolCall) hooks.PreOutcome
}

// AfterToolCallHook (after_tool_call) rewrites or annotates a tool result
// before it is persisted and shown to the model.
type AfterToolCallHook interface {
	AfterToolCall(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome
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
		*c.notes = append(*c.notes, MiddlewareNote{Middleware: mw, Hook: "wrap_tool_call", CallID: c.CallID, Note: note})
	}
}

// CallCounts counts earlier tool calls by name.
type CallCounts struct {
	Run  map[string]int
	Task map[string]int
}

// ToolNext executes the tool (or the next wrapper).
type ToolNext func(ctx context.Context) (tool.Result, error)

// WrapToolCallHook (wrap_tool_call) wraps each tool execution (retry,
// limits, caching, result shaping). Returning without calling next
// short-circuits.
type WrapToolCallHook interface {
	WrapToolCall(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error)
}

// SetMiddleware swaps the engine-wide middleware (Config.Middleware);
// calls already in flight keep the chain they started with.
func (e *Engine) SetMiddleware(mws []Middleware) {
	e.mwMu.Lock()
	e.cfg.Middleware = append([]Middleware(nil), mws...)
	e.mwMu.Unlock()
}

// toolFor resolves a tool from the engine registry or from the
// definition's middleware chain (MiddlewareTools).
func (e *Engine) toolFor(def agent.Definition, name string) (tool.Tool, bool) {
	if t, ok := e.tools.Get(name); ok {
		return t, true
	}
	for _, m := range e.middlewareFor(def) {
		if mt, ok := m.(MiddlewareTools); ok {
			for _, t := range mt.Tools() {
				if t.Spec().Name == name {
					return t, true
				}
			}
		}
	}
	return nil, false
}

// middlewareToolDefs returns the ToolDefs contributed by mws.
func middlewareToolDefs(mws []Middleware, planOnly bool, have map[string]bool) []model.ToolDef {
	var out []model.ToolDef
	for _, m := range mws {
		mt, ok := m.(MiddlewareTools)
		if !ok {
			continue
		}
		for _, t := range mt.Tools() {
			s := t.Spec()
			if have[s.Name] || (planOnly && s.Effect != tool.EffectReadOnly) {
				continue
			}
			have[s.Name] = true
			out = append(out, model.ToolDef{Name: s.Name, Description: s.Description, InputSchema: s.InputSchema})
		}
	}
	return out
}

func (e *Engine) middlewareFor(def agent.Definition) []Middleware {
	e.mwMu.RLock()
	out := append([]Middleware(nil), e.cfg.Middleware...)
	e.mwMu.RUnlock()
	if e.cfg.DefinitionMiddleware != nil {
		out = append(out, e.cfg.DefinitionMiddleware(def)...)
	}
	return out
}

// beforeModel runs before_agent (first turn only) then before_model hooks
// in order, stopping once one finished the run; a failing hook is
// recorded and skipped (it never fails the run).
func (e *Engine) beforeModel(ctx context.Context, mws []Middleware, c *ModelCall, firstTurn bool) {
	for _, m := range mws {
		if mp, ok := m.(MiddlewarePrompt); ok && c.Request != nil {
			if add := mp.SystemPrompt(c); add != "" {
				if c.Request.System == "" {
					c.Request.System = add
				} else {
					c.Request.System += "\n\n" + add
				}
			}
		}
	}
	run := func(hook string, call func(Middleware) (bool, error)) {
		c.hook = hook
		for _, m := range mws {
			if c.finish != nil {
				return
			}
			if ok, err := call(m); ok && err != nil {
				c.notes = append(c.notes, MiddlewareNote{Middleware: m.Name(), Hook: hook, Note: "error: " + err.Error()})
			}
		}
	}
	if firstTurn {
		run("before_agent", func(m Middleware) (bool, error) {
			if h, ok := m.(BeforeAgentHook); ok {
				return true, h.BeforeAgent(ctx, c)
			}
			return false, nil
		})
	}
	run("before_model", func(m Middleware) (bool, error) {
		if h, ok := m.(BeforeModelHook); ok {
			return true, h.BeforeModel(ctx, c)
		}
		return false, nil
	})
}

// afterModel runs after_model hooks last to first on the response.
func (e *Engine) afterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) {
	c.hook = "after_model"
	for i := len(mws) - 1; i >= 0; i-- {
		if h, ok := mws[i].(AfterModelHook); ok {
			if err := h.AfterModel(ctx, c, msg); err != nil {
				c.notes = append(c.notes, MiddlewareNote{Middleware: mws[i].Name(), Hook: "after_model", Note: "error: " + err.Error()})
			}
		}
	}
}

// afterAgent runs after_agent hooks last to first (post-commit, best effort).
func (e *Engine) afterAgent(r AgentResult) {
	mws := e.middlewareFor(r.Definition)
	var notes []MiddlewareNote
	for i := len(mws) - 1; i >= 0; i-- {
		h, ok := mws[i].(AfterAgentHook)
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(e.ctx, 30*time.Second)
		if err := h.AfterAgent(ctx, r); err != nil {
			notes = append(notes, MiddlewareNote{Middleware: mws[i].Name(), Hook: "after_agent", Note: "error: " + err.Error()})
		}
		cancel()
	}
	e.recordMiddlewareNotes(r.Scope, r.TaskID, r.RunID, notes)
}

func hasAfterAgent(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := m.(*FuncMiddleware); ok {
			if fm.AfterAgentFn != nil {
				return true
			}
			continue
		}
		if _, ok := m.(AfterAgentHook); ok {
			return true
		}
	}
	return false
}

// guardRunner adapts the before/after_tool_call hooks of a chain into the
// engine's tool-guard pipeline (merged with Config.Hooks / DefinitionHooks).
type guardRunner struct {
	e   *Engine
	mws []Middleware
}

func (g guardRunner) call(toolName string, input json.RawMessage, runID, taskID string) *ToolCall {
	spec := tool.Spec{Name: toolName}
	if t, ok := g.e.tools.Get(toolName); ok {
		spec = t.Spec()
	}
	return &ToolCall{RunID: runID, TaskID: taskID, Spec: spec, Input: input}
}

func (g guardRunner) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome {
	var out hooks.PreOutcome
	c := g.call(toolName, input, runID, taskID)
	for _, m := range g.mws {
		h, ok := m.(BeforeToolCallHook)
		if !ok {
			continue
		}
		o := h.BeforeToolCall(ctx, c)
		for i := range o.Traces {
			if o.Traces[i].Matcher == "" {
				o.Traces[i].Matcher = m.Name()
			}
		}
		out.Traces = append(out.Traces, o.Traces...)
		if o.Decision > out.Decision {
			out.Decision, out.Reason = o.Decision, o.Reason
		}
		if out.Decision == hooks.DecDeny {
			break
		}
	}
	return out
}

func (g guardRunner) Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) hooks.PostOutcome {
	var out hooks.PostOutcome
	c := g.call(toolName, input, runID, taskID)
	text, changed := resText, false
	for i := len(g.mws) - 1; i >= 0; i-- {
		h, ok := g.mws[i].(AfterToolCallHook)
		if !ok {
			continue
		}
		o := h.AfterToolCall(ctx, c, text, isErr || out.IsError)
		if o.Text != nil {
			text, changed = *o.Text, true
		}
		out.Append += o.Append
		out.IsError = out.IsError || o.IsError
		out.Traces = append(out.Traces, o.Traces...)
	}
	if changed {
		out.Text = &text
	}
	return out
}

func hasGuard(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := m.(*FuncMiddleware); ok {
			if fm.BeforeToolCallFn != nil || fm.AfterToolCallFn != nil {
				return true
			}
			continue
		}
		if _, ok := m.(BeforeToolCallHook); ok {
			return true
		}
		if _, ok := m.(AfterToolCallHook); ok {
			return true
		}
	}
	return false
}

// wrapModel nests the wrap_model_call hooks around call.
func wrapModel(mws []Middleware, c *ModelCall, call ModelNext) ModelNext {
	next := call
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := mws[i].(WrapModelCallHook)
		if !ok {
			continue
		}
		inner := next
		next = func(ctx context.Context, req *model.Request) (*schema.Message, error) {
			c.Request, c.hook = req, "wrap_model_call"
			return w.WrapModelCall(ctx, c, inner)
		}
	}
	return next
}

// wrapTool nests the wrap_tool_call hooks around exec.
func wrapTool(mws []Middleware, c *ToolCall, exec ToolNext) ToolNext {
	next := exec
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := mws[i].(WrapToolCallHook)
		if !ok {
			continue
		}
		inner := next
		next = func(ctx context.Context) (tool.Result, error) { return w.WrapToolCall(ctx, c, inner) }
	}
	return next
}

func hasToolWrapper(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := m.(*FuncMiddleware); ok {
			if fm.WrapToolCallFn != nil {
				return true
			}
			continue
		}
		if _, ok := m.(WrapToolCallHook); ok {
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
		if fm, ok := m.(*FuncMiddleware); ok {
			if fm.Stateful {
				return true
			}
			continue
		}
		if _, ok := m.(StatefulMiddleware); ok {
			return true
		}
	}
	return false
}

// FuncMiddleware is the decorator- and bundle-style way to write custom
// middleware in Go without defining a new struct type per middleware.
// Set any combination of fields: ToolsList + Prompt + hook functions.
type FuncMiddleware struct {
	ID               string
	ToolsList        []tool.Tool
	Prompt           string
	PromptFn         func(c *ModelCall) string
	Stateful         bool
	BeforeAgentFn    func(ctx context.Context, c *ModelCall) error
	BeforeModelFn    func(ctx context.Context, c *ModelCall) error
	AfterModelFn     func(ctx context.Context, c *ModelCall, msg *schema.Message) error
	WrapModelCallFn  func(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error)
	BeforeToolCallFn func(ctx context.Context, c *ToolCall) hooks.PreOutcome
	WrapToolCallFn   func(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error)
	AfterToolCallFn  func(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome
	AfterAgentFn     func(ctx context.Context, r AgentResult) error
}

func (f *FuncMiddleware) Name() string {
	if f.ID != "" {
		return f.ID
	}
	return "custom"
}

func (f *FuncMiddleware) Tools() []tool.Tool { return f.ToolsList }

func (f *FuncMiddleware) SystemPrompt(c *ModelCall) string {
	if f.PromptFn != nil {
		return f.PromptFn(c)
	}
	return f.Prompt
}

func (f *FuncMiddleware) BeforeAgent(ctx context.Context, c *ModelCall) error {
	if f.BeforeAgentFn != nil {
		return f.BeforeAgentFn(ctx, c)
	}
	return nil
}

func (f *FuncMiddleware) BeforeModel(ctx context.Context, c *ModelCall) error {
	if f.BeforeModelFn != nil {
		return f.BeforeModelFn(ctx, c)
	}
	return nil
}

func (f *FuncMiddleware) AfterModel(ctx context.Context, c *ModelCall, msg *schema.Message) error {
	if f.AfterModelFn != nil {
		return f.AfterModelFn(ctx, c, msg)
	}
	return nil
}

func (f *FuncMiddleware) WrapModelCall(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error) {
	if f.WrapModelCallFn != nil {
		return f.WrapModelCallFn(ctx, c, next)
	}
	return next(ctx, c.Request)
}

func (f *FuncMiddleware) BeforeToolCall(ctx context.Context, c *ToolCall) hooks.PreOutcome {
	if f.BeforeToolCallFn != nil {
		return f.BeforeToolCallFn(ctx, c)
	}
	return hooks.PreOutcome{}
}

func (f *FuncMiddleware) WrapToolCall(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error) {
	if f.WrapToolCallFn != nil {
		return f.WrapToolCallFn(ctx, c, next)
	}
	return next(ctx)
}

func (f *FuncMiddleware) AfterToolCall(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome {
	if f.AfterToolCallFn != nil {
		return f.AfterToolCallFn(ctx, c, text, isErr)
	}
	return hooks.PostOutcome{}
}

func (f *FuncMiddleware) AfterAgent(ctx context.Context, r AgentResult) error {
	if f.AfterAgentFn != nil {
		return f.AfterAgentFn(ctx, r)
	}
	return nil
}

// One-line decorator-style constructors (LangChain @before_model, @wrap_tool_call, etc.).

func BeforeAgent(name string, fn func(ctx context.Context, c *ModelCall) error) Middleware {
	return &FuncMiddleware{ID: name, BeforeAgentFn: fn}
}

func BeforeModel(name string, fn func(ctx context.Context, c *ModelCall) error) Middleware {
	return &FuncMiddleware{ID: name, BeforeModelFn: fn}
}

func AfterModel(name string, fn func(ctx context.Context, c *ModelCall, msg *schema.Message) error) Middleware {
	return &FuncMiddleware{ID: name, AfterModelFn: fn}
}

func WrapModelCall(name string, fn func(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error)) Middleware {
	return &FuncMiddleware{ID: name, WrapModelCallFn: fn}
}

func BeforeToolCall(name string, fn func(ctx context.Context, c *ToolCall) hooks.PreOutcome) Middleware {
	return &FuncMiddleware{ID: name, BeforeToolCallFn: fn}
}

func WrapToolCall(name string, fn func(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error)) Middleware {
	return &FuncMiddleware{ID: name, WrapToolCallFn: fn}
}

func AfterToolCall(name string, fn func(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome) Middleware {
	return &FuncMiddleware{ID: name, AfterToolCallFn: fn}
}

func AfterAgent(name string, fn func(ctx context.Context, r AgentResult) error) Middleware {
	return &FuncMiddleware{ID: name, AfterAgentFn: fn}
}

// StatefulMiddleware marks middleware that reads or writes State (the
// engine only loads state for chains that contain one).
type StatefulMiddleware interface {
	UsesState()
}

func hasToolUse(m *schema.Message) bool {
	for _, b := range m.Content {
		if b.Type == schema.BlockToolUse {
			return true
		}
	}
	return false
}
