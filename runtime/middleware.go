package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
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
//	  prepare_tool_call PrepareToolCallHook rewrite a proposed call's input (before guards/policy/approval)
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
//     prepare_tool_call rewrites it before the reply is persisted (and
//     before guards, policy and approval); wrap_tool_call sees the input,
//     it cannot swap it.
//   - A failing hook (error or panic) follows the middleware's FailMode:
//     fail-open hooks are noted and skipped, fail-closed ones fail the run
//     (model hooks, prepare_tool_call), deny the call (before_tool_call)
//     or withhold the result (after_tool_call). Tool guards fail closed
//     by default, everything else fails open.
type Middleware interface {
	Name() string
}

// FailMode decides what a failing hook — a returned error or a panic —
// does to the run.
type FailMode int

const (
	// FailDefault is FailClosed for the tool guards (before_tool_call /
	// after_tool_call) and FailOpen for every other hook.
	FailDefault FailMode = iota
	// FailOpen records the failure as a note and continues as if the
	// hook had not run.
	FailOpen
	// FailClosed stops: before_agent / before_model / after_model /
	// prepare_tool_call fail the run, before_tool_call denies the call,
	// after_tool_call withholds the result.
	FailClosed
)

// FailModer lets a middleware pick its FailMode (guards, budgets and
// redaction usually want FailClosed).
type FailModer interface {
	FailMode() FailMode
}

// Phase is a middleware's slot in a stack built by middleware.Stack:
// lower phases come first (their before_* hooks run earlier, their
// wrappers sit outside, their after_* hooks run later). The engine itself
// runs a chain in the order it is given; phases only order stacks.
type Phase int

const (
	// PhaseDefault (unplaced) sorts after every phase, in insertion order.
	PhaseDefault Phase = 0
	// PhaseGuard: early refusals and fast paths (keyword replies).
	PhaseGuard Phase = 10
	// PhaseBudget: budgets that must stop everything else.
	PhaseBudget Phase = 20
	// PhaseCapability: capability units (tools + prompts).
	PhaseCapability Phase = 30
	// PhaseContext: request shaping (tool selection, context editing).
	PhaseContext Phase = 40
	// PhaseTool: tool wrappers (limit before retry).
	PhaseTool Phase = 50
	// PhaseShape: reply shaping in after_model (grading, checks, redaction).
	PhaseShape Phase = 60
	// PhaseObserve: after_agent observers.
	PhaseObserve Phase = 70
)

// Placement is where a middleware asks to sit in a stack: its phase plus
// ordering constraints on other middleware names in the same stack.
type Placement struct {
	Phase  Phase    `json:"phase,omitempty"`
	After  []string `json:"after,omitempty"`
	Before []string `json:"before,omitempty"`
}

// Placer lets a middleware declare its Placement.
type Placer interface {
	Placement() Placement
}

// failsClosed resolves m's FailMode for a hook (guard = tool guard hook).
func failsClosed(m Middleware, guard bool) bool {
	mode := FailDefault
	if fm, ok := Unwrap(m).(FailModer); ok {
		mode = fm.FailMode()
	}
	if mode == FailDefault {
		return guard
	}
	return mode == FailClosed
}

// protect runs fn, turning a panic into an error.
func protect(fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return fn()
}

// middlewareFailure is the run error of a fail-closed hook.
func middlewareFailure(mw, hook string, err error) error {
	return schema.Wrap(err, schema.CodeInternal, "middleware %s failed in %s", mw, hook)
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
	// useModel, set before the model call, routes it to another model.
	useModel string
	// failed is the run error of a fail-closed hook.
	failed error
	hook   string // the hook running (for notes)
	// history is the stored active context; edit a proposed fold of it.
	history []HistoryMessage
	edit    *HistoryEdit
	editBy  string
	// registry lists the engine's registered tools (RegisteredTools).
	registry func() []tool.Spec
	// cur is the middleware whose hook is running (permission checks).
	cur Middleware
	// timing sums the hooks' time (middleware.timing).
	timing callTiming
}

// UseModel, from before_agent / before_model, sends this model call to
// the engine model name instead of the definition's primary (LangChain's
// request.override(model=...)). The definition's model and fallbacks stay
// the fallback chain behind it. The engine records the model that served
// the call on message.completed, so a replay needs no extra state; an
// unknown name is noted and ignored.
func (c *ModelCall) UseModel(mw, name string) {
	if !c.permit(PermRouteModel) {
		return
	}
	c.useModel = name
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "routed the call to model " + name, Decision: DecisionRouteModel})
}

// fail records err as a hook failure of mw: a note, plus the run error
// when mw fails closed.
func (c *ModelCall) fail(m Middleware, err error) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: m.Name(), Hook: c.hook, Note: "error: " + err.Error(), Decision: DecisionError})
	if c.failed == nil && failsClosed(m, false) {
		c.failed = middlewareFailure(m.Name(), c.hook, err)
	}
}

// maxModelRetries bounds Retry per model call.
const maxModelRetries = 2

// Retry, from after_model, rejects the reply (it is not persisted) and asks
// the model again with feedback — LangChain's jump_to "model". At most
// two retries per call; the last reply then stands.
func (c *ModelCall) Retry(mw, feedback string) {
	if !c.permit(PermRejectReply) {
		return
	}
	c.retry = &feedback
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "reply rejected, asked again: " + feedback, Decision: DecisionRetry})
}

// Finish ends the run with text as the final answer instead of calling
// the model (LangChain's jump_to "end" from before_model): a cache hit, a
// guard, a budget stop. The answer is persisted like a model reply.
func (c *ModelCall) Finish(mw, text string) {
	if !c.permit(PermFinishRun) {
		return
	}
	c.finish = &text
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "finished the run without a model call", Decision: DecisionFinish})
}

// MiddlewareNote is one recorded middleware decision.
type MiddlewareNote struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"` // before_agent | before_model | after_model | wrap_model_call | wrap_tool_call | after_agent
	CallID     string `json:"call_id,omitempty"`
	Note       string `json:"note"`
	// OriginalInput is the tool input before a prepare_tool_call rewrite
	// (shown next to the approval request).
	OriginalInput json.RawMessage `json:"original_input,omitempty"`
	// Decision classifies the note for statistics: finish | retry |
	// route_model | history_edit | rewrite_input | permission_denied |
	// error | note.
	Decision string `json:"decision,omitempty"`
}

// Decision kinds of MiddlewareNote.
const (
	DecisionFinish       = "finish"
	DecisionRetry        = "retry"
	DecisionRouteModel   = "route_model"
	DecisionHistoryEdit  = "history_edit"
	DecisionRewriteInput = "rewrite_input"
	DecisionDenied       = "permission_denied"
	DecisionError        = "error"
	DecisionNote         = "note"
)

// Note records a decision of mw on this model call.
func (c *ModelCall) Note(mw, note string) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: note, Decision: noteDecision(note)})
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
	hook  string // "" = wrap_tool_call
}

// Note records a decision of mw on this tool call.
func (c *ToolCall) Note(mw, note string) {
	if c.notes != nil {
		hook := c.hook
		if hook == "" {
			hook = "wrap_tool_call"
		}
		*c.notes = append(*c.notes, MiddlewareNote{Middleware: mw, Hook: hook, CallID: c.CallID, Note: note, Decision: noteDecision(note)})
	}
}

// PrepareToolCallHook (prepare_tool_call) may rewrite a proposed call's
// input — normalize paths, fill defaults, mask values — before the tool
// guards, policy and approval see it. It runs first to last on the final
// model reply, before that reply is persisted: the stored tool_use, the
// call record and the approval all carry the rewritten input, and every
// rewrite is noted with the original. Return nil to keep the input. After
// this point the input is frozen (wrap_tool_call cannot swap it).
// CallID is the provider's id (the engine may still normalize it).
type PrepareToolCallHook interface {
	PrepareToolCall(ctx context.Context, c *ToolCall) (json.RawMessage, error)
}

func hasPrepare(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := Unwrap(m).(*FuncMiddleware); ok {
			if fm.PrepareToolCallFn != nil {
				return true
			}
			continue
		}
		if _, ok := Unwrap(m).(PrepareToolCallHook); ok {
			return true
		}
	}
	return false
}

// prepareToolCalls runs the prepare_tool_call hooks over msg's tool_use
// blocks, rewriting their inputs in place. st is the turn's state (its
// writes commit with the turn). It returns the run error of a fail-closed
// hook.
func (e *Engine) prepareToolCalls(ctx context.Context, mws []Middleware, def agent.Definition, scope, taskID, runID string, msg *schema.Message, st *State) error {
	var notes []MiddlewareNote
	defer func() { e.recordMiddlewareNotes(scope, taskID, runID, notes) }()
	for i, b := range msg.Content {
		if b.Type != schema.BlockToolUse {
			continue
		}
		spec := tool.Spec{Name: b.ToolName}
		if t, ok := e.toolFor(def, b.ToolName); ok {
			spec = t.Spec()
		}
		c := &ToolCall{Scope: scope, TaskID: taskID, RunID: runID, CallID: b.ToolCallID, Spec: spec, Input: b.Input,
			State: st, notes: &notes, hook: "prepare_tool_call"}
		for _, m := range mws {
			h, ok := Unwrap(m).(PrepareToolCallHook)
			if !ok {
				continue
			}
			var out json.RawMessage
			err := protect(func() error {
				var err error
				out, err = h.PrepareToolCall(ctx, c)
				return err
			})
			if err == nil && out != nil && !isJSONObject(out) {
				err = fmt.Errorf("rewritten input is not a JSON object")
			}
			if err != nil {
				c.Note(m.Name(), "error: "+err.Error())
				if failsClosed(m, false) {
					return middlewareFailure(m.Name(), "prepare_tool_call", err)
				}
				continue
			}
			if out != nil && !bytes.Equal(out, c.Input) && !PermissionsOf(m).Has(PermPrepareInput) {
				c.Note(m.Name(), "permission denied: "+string(PermPrepareInput)+" is not granted")
				if failsClosed(m, false) {
					return middlewareFailure(m.Name(), "prepare_tool_call", errPermission(PermPrepareInput))
				}
				continue
			}
			if out != nil && !bytes.Equal(out, c.Input) {
				notes = append(notes, MiddlewareNote{Middleware: m.Name(), Hook: "prepare_tool_call", CallID: b.ToolCallID,
					Note: fmt.Sprintf("rewrote the %s input (was: %s)", b.ToolName, truncStr(string(c.Input), 1000)), OriginalInput: c.Input, Decision: DecisionRewriteInput})
				c.Input = out
			}
		}
		msg.Content[i].Input = c.Input
	}
	return nil
}

func isJSONObject(raw json.RawMessage) bool {
	var v map[string]json.RawMessage
	return json.Unmarshal(raw, &v) == nil && v != nil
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
		if mt, ok := Unwrap(m).(MiddlewareTools); ok {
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
		mt, ok := Unwrap(m).(MiddlewareTools)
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
	chain, _ := e.chainFor(def)
	return chain
}

// chainFor is def's chain — kernel capabilities, engine-wide and
// definition middleware — plus the kernel tools a Without suppressed.
func (e *Engine) chainFor(def agent.Definition) ([]Middleware, map[string]bool) {
	e.mwMu.RLock()
	out := append([]Middleware(nil), e.cfg.Middleware...)
	e.mwMu.RUnlock()
	if e.cfg.DefinitionMiddleware != nil {
		out = append(out, e.cfg.DefinitionMiddleware(def)...)
	}
	return e.assembleChain(def, out)
}

// beforeModel runs before_agent (first turn only) then before_model hooks
// in order, stopping once one finished the run or failed closed; a
// fail-open failure is recorded and skipped.
func (e *Engine) beforeModel(ctx context.Context, mws []Middleware, c *ModelCall, firstTurn bool) {
	runBeforeModel(ctx, mws, c, firstTurn)
}

// PrepareOutcome is what the before_* hooks decided for one model call.
type PrepareOutcome struct {
	// Finish is the answer of a hook that ended the run (nil = none).
	Finish *string
	// UseModel is the model a hook routed the call to ("" = none).
	UseModel string
	// Err is the run error of a fail-closed hook.
	Err   error
	Notes []MiddlewareNote
	// HistoryEdit is the fold a hook proposed (nil = none).
	HistoryEdit *HistoryEdit
}

// RunBeforeModel runs the system-prompt, before_agent (firstTurn) and
// before_model hooks of mws on c exactly as the engine does before a model
// call — without an engine, for tests and contract checks (middleware/mwtest).
// c.Request is edited in place; c.State (may be nil) collects the writes.
func RunBeforeModel(ctx context.Context, mws []Middleware, c *ModelCall, firstTurn bool) PrepareOutcome {
	runBeforeModel(ctx, mws, c, firstTurn)
	out := PrepareOutcome{Finish: c.finish, UseModel: c.useModel, Err: c.failed, Notes: append([]MiddlewareNote(nil), c.notes...)}
	if c.edit != nil {
		ed := *c.edit
		out.HistoryEdit = &ed
	}
	return out
}

func runBeforeModel(ctx context.Context, mws []Middleware, c *ModelCall, firstTurn bool) {
	c.hook = "system_prompt"
	for _, m := range mws {
		mp, ok := Unwrap(m).(MiddlewarePrompt)
		if !ok || c.Request == nil {
			continue
		}
		var add string
		if err := protect(func() error { add = mp.SystemPrompt(c); return nil }); err != nil {
			c.fail(m, err)
			if c.failed != nil {
				return
			}
			continue
		}
		if add == "" {
			continue
		}
		if c.Request.System == "" {
			c.Request.System = add
		} else {
			c.Request.System += "\n\n" + add
		}
	}
	run := func(hook string, call func(Middleware) error) {
		c.hook = hook
		for _, m := range mws {
			if c.finish != nil || c.failed != nil {
				return
			}
			restricted := !PermissionsOf(m).Has(PermGrantTools)
			var before map[string]bool
			if restricted && c.Request != nil {
				before = toolNameSet(c.Request.Tools)
			}
			c.cur = m
			start := time.Now()
			err := protect(func() error { return call(m) })
			c.time(m.Name(), hook, time.Since(start))
			c.cur = nil
			if err != nil {
				c.fail(m, err)
			}
			// offering a tool the request did not offer needs grant_tools
			if restricted && c.Request != nil {
				kept, added := c.Request.Tools[:0:0], false
				for _, d := range c.Request.Tools {
					if before[d.Name] {
						kept = append(kept, d)
					} else {
						added = true
					}
				}
				if added {
					c.Request.Tools = kept
					c.hook = hook
					c.deny(m, PermGrantTools)
				}
			}
		}
	}
	if firstTurn {
		run("before_agent", func(m Middleware) error {
			if h, ok := Unwrap(m).(BeforeAgentHook); ok {
				return h.BeforeAgent(ctx, c)
			}
			return nil
		})
	}
	run("before_model", func(m Middleware) error {
		if h, ok := Unwrap(m).(BeforeModelHook); ok {
			return h.BeforeModel(ctx, c)
		}
		return nil
	})
}

// AfterOutcome is what the after_model hooks decided for one reply.
type AfterOutcome struct {
	// Retry is the feedback of a hook that sent the reply back (nil = none).
	Retry *string
	// Err is the run error of a fail-closed hook.
	Err   error
	Notes []MiddlewareNote
}

// RunAfterModel runs the after_model hooks of mws on msg exactly as the
// engine does (last to first, permission-checked) — without an engine, for
// tests and contract checks (middleware/mwtest). msg is edited in place.
func RunAfterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) AfterOutcome {
	runAfterModel(ctx, mws, c, msg)
	return AfterOutcome{Retry: c.retry, Err: c.failed, Notes: append([]MiddlewareNote(nil), c.notes...)}
}

// afterModel runs after_model hooks last to first on the response,
// stopping at the first fail-closed failure.
func (e *Engine) afterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) {
	runAfterModel(ctx, mws, c, msg)
}

func runAfterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) {
	c.hook = "after_model"
	for i := len(mws) - 1; i >= 0 && c.failed == nil; i-- {
		h, ok := Unwrap(mws[i]).(AfterModelHook)
		if !ok {
			continue
		}
		perms := PermissionsOf(mws[i])
		var snap *schema.Message
		if perms != nil {
			snap = cloneMessage(msg)
		}
		c.cur = mws[i]
		start := time.Now()
		err := protect(func() error { return h.AfterModel(ctx, c, msg) })
		c.time(mws[i].Name(), "after_model", time.Since(start))
		c.cur = nil
		if err != nil {
			c.fail(mws[i], err)
		}
		if snap != nil {
			// a restricted middleware's edits are checked part by part:
			// reply text needs edit_reply, tool_use blocks
			// prepare_tool_input; a refused edit is undone
			textChanged, toolsChanged := diffReply(snap, msg)
			if (textChanged && !perms.Has(PermEditReply)) || (toolsChanged && !perms.Has(PermPrepareInput)) {
				*msg = *snap
				c.hook = "after_model"
				if toolsChanged && !perms.Has(PermPrepareInput) {
					c.deny(mws[i], PermPrepareInput)
				} else {
					c.deny(mws[i], PermEditReply)
				}
			}
		}
	}
}

func toolNameSet(defs []model.ToolDef) map[string]bool {
	out := make(map[string]bool, len(defs))
	for _, d := range defs {
		out[d.Name] = true
	}
	return out
}

func cloneMessage(m *schema.Message) *schema.Message {
	raw, _ := json.Marshal(m)
	var out schema.Message
	_ = json.Unmarshal(raw, &out)
	return &out
}

// diffReply reports whether the text or the tool_use blocks of a reply
// changed.
func diffReply(before, after *schema.Message) (text, tools bool) {
	part := func(m *schema.Message, want bool) string {
		var parts []schema.Block
		for _, b := range m.Content {
			if (b.Type == schema.BlockToolUse) == want {
				parts = append(parts, b)
			}
		}
		raw, _ := json.Marshal(parts)
		return string(raw)
	}
	return part(before, false) != part(after, false), part(before, true) != part(after, true)
}

// afterAgent runs after_agent hooks last to first (post-commit, best effort).
func (e *Engine) afterAgent(r AgentResult) {
	mws := e.middlewareFor(r.Definition)
	var notes []MiddlewareNote
	for i := len(mws) - 1; i >= 0; i-- {
		h, ok := Unwrap(mws[i]).(AfterAgentHook)
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(e.ctx, 30*time.Second)
		if err := protect(func() error { return h.AfterAgent(ctx, r) }); err != nil {
			notes = append(notes, MiddlewareNote{Middleware: mws[i].Name(), Hook: "after_agent", Note: "error: " + err.Error(), Decision: DecisionError})
		}
		cancel()
	}
	e.recordMiddlewareNotes(r.Scope, r.TaskID, r.RunID, notes)
}

func hasAfterAgent(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := Unwrap(m).(*FuncMiddleware); ok {
			if fm.AfterAgentFn != nil {
				return true
			}
			continue
		}
		if _, ok := Unwrap(m).(AfterAgentHook); ok {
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

func (g guardRunner) call(ctx context.Context, toolName string, input json.RawMessage, runID, taskID string) *ToolCall {
	spec := tool.Spec{Name: toolName}
	if t, ok := g.e.tools.Get(toolName); ok {
		spec = t.Spec()
	}
	id, _ := ctx.Value(callIDKey{}).(string)
	return &ToolCall{RunID: runID, TaskID: taskID, CallID: id, Spec: spec, Input: input}
}

// callIDKey carries the tool call id to the guard hooks (the HookRunner
// interface predates it).
type callIDKey struct{}

func withCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, callIDKey{}, id)
}

func (g guardRunner) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome {
	var out hooks.PreOutcome
	c := g.call(ctx, toolName, input, runID, taskID)
	for _, m := range g.mws {
		h, ok := Unwrap(m).(BeforeToolCallHook)
		if !ok {
			continue
		}
		var o hooks.PreOutcome
		if err := protect(func() error { o = h.BeforeToolCall(ctx, c); return nil }); err != nil {
			o = hooks.PreOutcome{Traces: []hooks.Trace{{Event: hooks.EventPreToolUse, Matcher: m.Name(), Err: err.Error()}}}
			if failsClosed(m, true) {
				o.Decision, o.Reason = hooks.DecDeny, "middleware "+m.Name()+" failed: "+err.Error()
				o.Traces[0].Decision = "deny"
			}
		}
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
	c := g.call(ctx, toolName, input, runID, taskID)
	text, changed := resText, false
	for i := len(g.mws) - 1; i >= 0; i-- {
		h, ok := Unwrap(g.mws[i]).(AfterToolCallHook)
		if !ok {
			continue
		}
		var o hooks.PostOutcome
		if err := protect(func() error { o = h.AfterToolCall(ctx, c, text, isErr || out.IsError); return nil }); err != nil {
			o = hooks.PostOutcome{Traces: []hooks.Trace{{Event: hooks.EventPostToolUse, Matcher: g.mws[i].Name(), Err: err.Error()}}}
			if failsClosed(g.mws[i], true) {
				withheld := "[result withheld: middleware " + g.mws[i].Name() + " failed: " + err.Error() + "]"
				o.Text, o.IsError = &withheld, true
			}
		}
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
		if fm, ok := Unwrap(m).(*FuncMiddleware); ok {
			if fm.BeforeToolCallFn != nil || fm.AfterToolCallFn != nil {
				return true
			}
			continue
		}
		if _, ok := Unwrap(m).(BeforeToolCallHook); ok {
			return true
		}
		if _, ok := Unwrap(m).(AfterToolCallHook); ok {
			return true
		}
	}
	return false
}

// wrapModel nests the wrap_model_call hooks around call. A panicking
// wrapper fails the call whatever its FailMode (it may already have
// called next, so skipping it is not an option).
func wrapModel(mws []Middleware, c *ModelCall, call ModelNext) ModelNext {
	next := call
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := Unwrap(mws[i]).(WrapModelCallHook)
		if !ok {
			continue
		}
		inner, name := next, mws[i].Name()
		mw := mws[i]
		next = func(ctx context.Context, req *model.Request) (msg *schema.Message, err error) {
			c.Request, c.hook = req, "wrap_model_call"
			prev := c.cur
			c.cur = mw
			defer func() { c.cur = prev }()
			if perr := protect(func() error { msg, err = w.WrapModelCall(ctx, c, inner); return nil }); perr != nil {
				return nil, middlewareFailure(name, "wrap_model_call", perr)
			}
			return msg, err
		}
	}
	return next
}

// toolOwner is the middleware that bundles tool name ("" = none).
func toolOwner(mws []Middleware, name string) string {
	for _, m := range mws {
		mt, ok := Unwrap(m).(MiddlewareTools)
		if !ok {
			continue
		}
		for _, t := range mt.Tools() {
			if t.Spec().Name == name {
				return m.Name()
			}
		}
	}
	return ""
}

// wrapTool nests the wrap_tool_call hooks around exec. A restricted
// wrapper that answers a call itself — a non-error result without calling
// next — needs answer_tool; without it the answer is discarded and the
// tool runs (fail-closed wrappers fail the call instead). Blocking (an
// error result) and retrying are always allowed.
func wrapTool(mws []Middleware, c *ToolCall, exec ToolNext) ToolNext {
	next := exec
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := Unwrap(mws[i]).(WrapToolCallHook)
		if !ok {
			continue
		}
		inner, mw := next, mws[i]
		perms := PermissionsOf(mw)
		next = func(ctx context.Context) (tool.Result, error) {
			called := false
			r, err := w.WrapToolCall(ctx, c, func(ctx context.Context) (tool.Result, error) {
				called = true
				return inner(ctx)
			})
			if called || err != nil || r.IsError || perms == nil || perms.Has(PermAnswerTool) {
				return r, err
			}
			c.Note(mw.Name(), "permission denied: answer_tool (a result the tool did not produce was discarded)")
			if failsClosed(mw, false) {
				return tool.TextResult("middleware "+mw.Name()+" tried to answer the call without running the tool (permission denied: answer_tool)", true), nil
			}
			return inner(ctx)
		}
	}
	return next
}

func hasToolWrapper(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := Unwrap(m).(*FuncMiddleware); ok {
			if fm.WrapToolCallFn != nil {
				return true
			}
			continue
		}
		if _, ok := Unwrap(m).(WrapToolCallHook); ok {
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

// ChainEntry describes one middleware of a chain.
type ChainEntry struct {
	Name  string   `json:"name"`
	Type  string   `json:"type"`
	Hooks []string `json:"hooks,omitempty"`
	Phase Phase    `json:"phase,omitempty"`
	Fail  string   `json:"fail,omitempty"` // open | closed (explicit modes only)
	Tools []string `json:"tools,omitempty"`
	// ConfigDigest hashes the value's JSON form, when it has one (the
	// config itself is never recorded: it may hold secrets).
	ConfigDigest string `json:"config_digest,omitempty"`
	// Restricted marks a middleware under a Grant; Permissions is that
	// grant (possibly empty).
	Restricted  bool         `json:"restricted,omitempty"`
	Permissions []Permission `json:"permissions,omitempty"`
}

// ChainInfo describes a middleware chain; Digest (sha256 over Entries)
// identifies it, so audits can tell which chain a run used.
type ChainInfo struct {
	Digest  string       `json:"digest"`
	Entries []ChainEntry `json:"middleware"`
}

// DescribeChain returns the ChainInfo of mws.
func DescribeChain(mws []Middleware) ChainInfo {
	info := ChainInfo{Entries: make([]ChainEntry, 0, len(mws))}
	for _, m := range mws {
		ce := ChainEntry{Name: m.Name(), Type: fmt.Sprintf("%T", Unwrap(m)), Hooks: hookNames(m)}
		if ps := PermissionsOf(m); ps != nil {
			ce.Restricted, ce.Permissions = true, append([]Permission{}, ps...)
		}
		if p, ok := Unwrap(m).(Placer); ok {
			ce.Phase = p.Placement().Phase
		}
		if fm, ok := Unwrap(m).(FailModer); ok {
			switch fm.FailMode() {
			case FailOpen:
				ce.Fail = "open"
			case FailClosed:
				ce.Fail = "closed"
			}
		}
		if mt, ok := Unwrap(m).(MiddlewareTools); ok {
			for _, t := range mt.Tools() {
				ce.Tools = append(ce.Tools, t.Spec().Name)
			}
		}
		if _, isFunc := Unwrap(m).(*FuncMiddleware); !isFunc {
			if raw, err := json.Marshal(m); err == nil && string(raw) != "{}" && string(raw) != "null" {
				sum := sha256.Sum256(raw)
				ce.ConfigDigest = hex.EncodeToString(sum[:8])
			}
		}
		info.Entries = append(info.Entries, ce)
	}
	raw, _ := json.Marshal(info.Entries)
	sum := sha256.Sum256(raw)
	info.Digest = "sha256:" + hex.EncodeToString(sum[:])
	return info
}

// hookNames lists the hooks m takes part in (FuncMiddleware: the set fields).
func hookNames(m Middleware) []string {
	if f, ok := Unwrap(m).(*FuncMiddleware); ok {
		var out []string
		for _, h := range []struct {
			name string
			set  bool
		}{{"system_prompt", f.Prompt != "" || f.PromptFn != nil}, {"before_agent", f.BeforeAgentFn != nil},
			{"before_model", f.BeforeModelFn != nil}, {"wrap_model_call", f.WrapModelCallFn != nil},
			{"after_model", f.AfterModelFn != nil}, {"prepare_tool_call", f.PrepareToolCallFn != nil},
			{"before_tool_call", f.BeforeToolCallFn != nil}, {"wrap_tool_call", f.WrapToolCallFn != nil},
			{"after_tool_call", f.AfterToolCallFn != nil}, {"after_agent", f.AfterAgentFn != nil}} {
			if h.set {
				out = append(out, h.name)
			}
		}
		return out
	}
	var out []string
	add := func(ok bool, name string) {
		if ok {
			out = append(out, name)
		}
	}
	_, ok := Unwrap(m).(MiddlewarePrompt)
	add(ok, "system_prompt")
	_, ok = Unwrap(m).(BeforeAgentHook)
	add(ok, "before_agent")
	_, ok = Unwrap(m).(BeforeModelHook)
	add(ok, "before_model")
	_, ok = Unwrap(m).(WrapModelCallHook)
	add(ok, "wrap_model_call")
	_, ok = Unwrap(m).(AfterModelHook)
	add(ok, "after_model")
	_, ok = Unwrap(m).(PrepareToolCallHook)
	add(ok, "prepare_tool_call")
	_, ok = Unwrap(m).(BeforeToolCallHook)
	add(ok, "before_tool_call")
	_, ok = Unwrap(m).(WrapToolCallHook)
	add(ok, "wrap_tool_call")
	_, ok = Unwrap(m).(AfterToolCallHook)
	add(ok, "after_tool_call")
	_, ok = Unwrap(m).(AfterAgentHook)
	add(ok, "after_agent")
	return out
}

// HookTiming is one slow middleware hook of a model call.
type HookTiming struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"`
	MS         int64  `json:"ms"`
}

type callTiming struct {
	total time.Duration
	slow  []HookTiming
}

func (c *ModelCall) time(mw, hook string, d time.Duration) {
	c.timing.total += d
	if d >= time.Millisecond {
		c.timing.slow = append(c.timing.slow, HookTiming{mw, hook, d.Milliseconds()})
	}
}

// recordMiddlewareTiming emits the call's middleware time when it is
// noticeable (≥ 1 ms in total), so slow middleware shows in traces.
func (e *Engine) recordMiddlewareTiming(c *ModelCall) {
	if c == nil || c.timing.total < time.Millisecond {
		return
	}
	e.recordEvent(&schema.Event{Scope: c.Scope, TaskID: c.TaskID, RunID: c.RunID, Type: schema.EventMiddlewareTiming,
		Data: eventData(struct {
			Turn    int          `json:"turn"`
			TotalMS int64        `json:"total_ms"`
			Slow    []HookTiming `json:"slow,omitempty"`
		}{c.Turn, c.timing.total.Milliseconds(), c.timing.slow})})
}

// recordMiddlewareNotes emits middleware.applied events (best effort).
func (e *Engine) recordMiddlewareNotes(scope, taskID, runID string, notes []MiddlewareNote) {
	for _, n := range notes {
		e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventMiddlewareApplied, Data: eventData(n)})
	}
}

func usesState(mws []Middleware) bool {
	for _, m := range mws {
		if fm, ok := Unwrap(m).(*FuncMiddleware); ok {
			if fm.Stateful {
				return true
			}
			continue
		}
		if _, ok := Unwrap(m).(StatefulMiddleware); ok {
			return true
		}
	}
	return false
}

// FuncMiddleware is the decorator- and bundle-style way to write custom
// middleware in Go without defining a new struct type per middleware.
// Set any combination of fields: ToolsList + Prompt + hook functions.
type FuncMiddleware struct {
	ID                string
	ToolsList         []tool.Tool
	Prompt            string
	PromptFn          func(c *ModelCall) string
	Stateful          bool
	Fail              FailMode
	Place             Placement
	BeforeAgentFn     func(ctx context.Context, c *ModelCall) error
	BeforeModelFn     func(ctx context.Context, c *ModelCall) error
	AfterModelFn      func(ctx context.Context, c *ModelCall, msg *schema.Message) error
	WrapModelCallFn   func(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error)
	PrepareToolCallFn func(ctx context.Context, c *ToolCall) (json.RawMessage, error)
	BeforeToolCallFn  func(ctx context.Context, c *ToolCall) hooks.PreOutcome
	WrapToolCallFn    func(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error)
	AfterToolCallFn   func(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome
	AfterAgentFn      func(ctx context.Context, r AgentResult) error
}

func (f *FuncMiddleware) Name() string {
	if f.ID != "" {
		return f.ID
	}
	return "custom"
}

func (f *FuncMiddleware) Tools() []tool.Tool { return f.ToolsList }

func (f *FuncMiddleware) FailMode() FailMode { return f.Fail }

func (f *FuncMiddleware) Placement() Placement { return f.Place }

func (f *FuncMiddleware) PrepareToolCall(ctx context.Context, c *ToolCall) (json.RawMessage, error) {
	if f.PrepareToolCallFn != nil {
		return f.PrepareToolCallFn(ctx, c)
	}
	return nil, nil
}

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

func PrepareToolCall(name string, fn func(ctx context.Context, c *ToolCall) (json.RawMessage, error)) Middleware {
	return &FuncMiddleware{ID: name, PrepareToolCallFn: fn}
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

// noteDecision classifies a free-form note (error and permission notes
// written through Note keep their kind).
func noteDecision(note string) string {
	switch {
	case strings.HasPrefix(note, "permission denied"):
		return DecisionDenied
	case strings.HasPrefix(note, "error:"):
		return DecisionError
	}
	return DecisionNote
}
