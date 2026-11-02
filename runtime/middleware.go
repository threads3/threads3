package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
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
	// calls, when set before the model call, are proposed instead of it.
	calls []PlannedCall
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

// PlannedCall is one tool call a middleware proposes instead of the model
// (CallTools). Input must be a JSON object (nil = {}).
type PlannedCall struct {
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input,omitempty"`
}

// CallTools, from before_agent / before_model, skips this model call and
// proposes calls as if the model had (LangChain's jump_to "tools"): a
// deterministic first step, a cached plan, a forced lookup. The engine
// persists them as an assistant reply with tool_use blocks, so they then
// take the normal path — prepare_tool_call, guards, policy, approval,
// the tool grant (only offered or granted tools run) — and the model is
// called on the next turn with their results. after_model does not run
// (there is no model reply). Decide from the request, history and state
// only — the recovery contract of before_model applies — and stop once
// the results are in the history, or every turn repeats the calls until
// the turn budget runs out. Invalid calls are noted and ignored.
func (c *ModelCall) CallTools(mw string, calls ...PlannedCall) {
	if !c.permit(PermCallTools) {
		return
	}
	if len(calls) == 0 {
		c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "error: CallTools without calls ignored", Decision: DecisionError})
		return
	}
	out := make([]PlannedCall, len(calls))
	names := make([]string, len(calls))
	for i, pc := range calls {
		if pc.Input == nil {
			pc.Input = json.RawMessage(`{}`)
		}
		if pc.Name == "" || !isJSONObject(pc.Input) {
			c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook,
				Note: fmt.Sprintf("error: CallTools ignored: call %d needs a tool name and a JSON object input", i+1), Decision: DecisionError})
			return
		}
		out[i] = PlannedCall{Name: pc.Name, Input: append(json.RawMessage(nil), pc.Input...)}
		names[i] = pc.Name
	}
	c.calls = out
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "called tools without a model call: " + strings.Join(names, ", "), Decision: DecisionCallTools})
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
	// Decision classifies the note for statistics: finish | call_tools |
	// retry | route_model | history_edit | rewrite_input |
	// permission_denied | error | note.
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

// PrepareOutcome is what the before_* hooks decided for one model call.
type PrepareOutcome struct {
	// Finish is the answer of a hook that ended the run (nil = none).
	Finish *string
	// Calls are the tool calls a hook proposed instead of the model call
	// (nil = none).
	Calls []PlannedCall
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
	out := PrepareOutcome{Finish: c.finish, Calls: c.calls, UseModel: c.useModel, Err: c.failed, Notes: append([]MiddlewareNote(nil), c.notes...)}
	if c.edit != nil {
		ed := *c.edit
		out.HistoryEdit = &ed
	}
	return out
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
	// Warnings are LintChain's findings (not part of Digest).
	Warnings []string `json:"warnings,omitempty"`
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
	info.Warnings = LintChain(mws)
	return info
}

// HookLister lets a middleware that has every hook method (FuncMiddleware,
// adapters) say which hooks it actually takes part in. The engine reports
// (DescribeChain) and gates on this list instead of the methods it finds;
// hooks that are not listed must be no-ops. A type embedding
// FuncMiddleware inherits its Hooks: override Hooks when it adds hook
// methods of its own.
type HookLister interface {
	Hooks() []string
}

// hookOrder is every hook name, in the order DescribeChain reports them.
var hookOrder = [...]string{"system_prompt", "before_agent", "before_model", "wrap_model_call", "after_model",
	"prepare_tool_call", "before_tool_call", "wrap_tool_call", "after_tool_call", "after_agent"}

// implements reports whether u has the method of hook.
func implements(u Middleware, hook string) bool {
	var ok bool
	switch hook {
	case "system_prompt":
		_, ok = u.(MiddlewarePrompt)
	case "before_agent":
		_, ok = u.(BeforeAgentHook)
	case "before_model":
		_, ok = u.(BeforeModelHook)
	case "wrap_model_call":
		_, ok = u.(WrapModelCallHook)
	case "after_model":
		_, ok = u.(AfterModelHook)
	case "prepare_tool_call":
		_, ok = u.(PrepareToolCallHook)
	case "before_tool_call":
		_, ok = u.(BeforeToolCallHook)
	case "wrap_tool_call":
		_, ok = u.(WrapToolCallHook)
	case "after_tool_call":
		_, ok = u.(AfterToolCallHook)
	case "after_agent":
		_, ok = u.(AfterAgentHook)
	}
	return ok
}

// takesPart reports whether m takes part in hook: a FuncMiddleware when
// that field is set, a HookLister when it lists hook, any other value when
// it has the method. The engine skips the hook methods of the others (they
// are no-ops by the HookLister contract), so unset FuncMiddleware hooks
// cost nothing — no wrapper layer, reply snapshot or timing entry.
func takesPart(m Middleware, hook string) bool {
	switch u := Unwrap(m).(type) {
	case *FuncMiddleware:
		return u.has(hook)
	case HookLister:
		return slices.Contains(u.Hooks(), hook)
	default:
		return implements(u, hook)
	}
}

// hookNames lists the hooks m takes part in (a HookLister's own list).
func hookNames(m Middleware) []string {
	if hl, ok := Unwrap(m).(HookLister); ok {
		return hl.Hooks()
	}
	var out []string
	for _, h := range hookOrder {
		if implements(Unwrap(m), h) {
			out = append(out, h)
		}
	}
	return out
}

// LintChain reports likely mistakes in a chain without rejecting it:
//   - a middleware that takes part in no hook and contributes no tool or
//     seed — usually a hook method whose signature does not match the
//     interface, so Go never sees it and the hook silently never runs;
//   - a name used by more than one middleware — state namespaces, tool
//     ownership, notes and Stack edits all go by name.
//
// DescribeChain carries them, so they reach the run's middleware.chain
// event; the engine also logs each one once (Config.Logger).
func LintChain(mws []Middleware) []string {
	var out []string
	seen := map[string]int{}
	for _, m := range mws {
		seen[m.Name()]++
		if seen[m.Name()] == 2 {
			out = append(out, fmt.Sprintf("middleware %q: the name is used more than once in the chain", m.Name()))
		}
		u := Unwrap(m)
		_, tools := u.(MiddlewareTools)
		if fm, ok := u.(*FuncMiddleware); ok {
			tools = len(fm.ToolsList) > 0
		}
		_, seed := u.(MiddlewareSeed)
		if len(hookNames(m)) == 0 && !tools && !seed {
			out = append(out, fmt.Sprintf("middleware %q (%T) takes part in no hook and adds no tools: check the hook method signatures", m.Name(), u))
		}
	}
	return out
}

// HookTiming is one slow middleware hook of a model call.
type HookTiming struct {
	Middleware string `json:"middleware"`
	Hook       string `json:"hook"`
	MS         int64  `json:"ms"`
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

// Hooks lists the hooks whose fields are set (HookLister).
func (f *FuncMiddleware) Hooks() []string {
	var out []string
	for _, h := range hookOrder {
		if f.has(h) {
			out = append(out, h)
		}
	}
	return out
}

// has reports whether the field of hook is set.
func (f *FuncMiddleware) has(hook string) bool {
	switch hook {
	case "system_prompt":
		return f.Prompt != "" || f.PromptFn != nil
	case "before_agent":
		return f.BeforeAgentFn != nil
	case "before_model":
		return f.BeforeModelFn != nil
	case "wrap_model_call":
		return f.WrapModelCallFn != nil
	case "after_model":
		return f.AfterModelFn != nil
	case "prepare_tool_call":
		return f.PrepareToolCallFn != nil
	case "before_tool_call":
		return f.BeforeToolCallFn != nil
	case "wrap_tool_call":
		return f.WrapToolCallFn != nil
	case "after_tool_call":
		return f.AfterToolCallFn != nil
	case "after_agent":
		return f.AfterAgentFn != nil
	}
	return false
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
// Options cover what the decorator arguments do there:
//
//	runtime.BeforeModel("budget", fn, runtime.WithFailMode(runtime.FailClosed), runtime.WithState())

// Option configures a middleware built by a one-line constructor.
type Option func(*FuncMiddleware)

// WithFailMode sets the FailMode.
func WithFailMode(m FailMode) Option { return func(f *FuncMiddleware) { f.Fail = m } }

// WithPlacement sets the Placement (used by middleware.Stack).
func WithPlacement(p Placement) Option { return func(f *FuncMiddleware) { f.Place = p } }

// WithState marks the middleware stateful (it reads or writes c.State).
func WithState() Option { return func(f *FuncMiddleware) { f.Stateful = true } }

// WithTools bundles tools (offered and callable without listing them on
// the definition).
func WithTools(ts ...tool.Tool) Option {
	return func(f *FuncMiddleware) { f.ToolsList = append(f.ToolsList, ts...) }
}

// WithPrompt appends guidance to the system prompt on every model call.
func WithPrompt(text string) Option { return func(f *FuncMiddleware) { f.Prompt = text } }

func newFunc(f *FuncMiddleware, opts []Option) Middleware {
	for _, o := range opts {
		o(f)
	}
	return f
}

func BeforeAgent(name string, fn func(ctx context.Context, c *ModelCall) error, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, BeforeAgentFn: fn}, opts)
}

func BeforeModel(name string, fn func(ctx context.Context, c *ModelCall) error, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, BeforeModelFn: fn}, opts)
}

func AfterModel(name string, fn func(ctx context.Context, c *ModelCall, msg *schema.Message) error, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, AfterModelFn: fn}, opts)
}

func WrapModelCall(name string, fn func(ctx context.Context, c *ModelCall, next ModelNext) (*schema.Message, error), opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, WrapModelCallFn: fn}, opts)
}

func PrepareToolCall(name string, fn func(ctx context.Context, c *ToolCall) (json.RawMessage, error), opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, PrepareToolCallFn: fn}, opts)
}

func BeforeToolCall(name string, fn func(ctx context.Context, c *ToolCall) hooks.PreOutcome, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, BeforeToolCallFn: fn}, opts)
}

func WrapToolCall(name string, fn func(ctx context.Context, c *ToolCall, next ToolNext) (tool.Result, error), opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, WrapToolCallFn: fn}, opts)
}

func AfterToolCall(name string, fn func(ctx context.Context, c *ToolCall, text string, isErr bool) hooks.PostOutcome, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, AfterToolCallFn: fn}, opts)
}

func AfterAgent(name string, fn func(ctx context.Context, r AgentResult) error, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name, AfterAgentFn: fn}, opts)
}

// Bundle is a capability unit without hooks of its own (Deep Agents
// style): tools plus system-prompt guidance, configured with options.
//
//	runtime.Bundle("ticket", runtime.WithTools(getTicket), runtime.WithPrompt("问到工单时调用 get_ticket。"))
func Bundle(name string, opts ...Option) Middleware {
	return newFunc(&FuncMiddleware{ID: name}, opts)
}

// StatefulMiddleware marks middleware that reads or writes State (the
// engine only loads state for chains that contain one).
type StatefulMiddleware interface {
	UsesState()
}
