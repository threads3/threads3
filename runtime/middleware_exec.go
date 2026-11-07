package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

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

// fail records err as a hook failure of mw: a note, plus the run error
// when mw fails closed.
func (c *ModelCall) fail(m Middleware, err error) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: m.Name(), Hook: c.hook, Note: "error: " + err.Error(), Decision: DecisionError})
	if c.failed == nil && failsClosed(m, false) {
		c.failed = middlewareFailure(m.Name(), c.hook, err)
	}
}

// prepareToolCalls runs the prepare_tool_call hooks over msg's tool_use
// blocks, rewriting their inputs in place. st is the turn's state (its
// writes commit with the turn). It returns the run error of a fail-closed
// hook.
func (e *Engine) prepareToolCalls(ctx context.Context, mws []Middleware, scope, taskID, runID string, msg *schema.Message, st *State) error {
	var notes []MiddlewareNote
	defer func() { e.recordMiddlewareNotes(scope, taskID, runID, notes) }()
	return prepareCalls(ctx, mws, func(name string) tool.Spec { return e.specIn(mws, name) }, scope, taskID, runID, msg, st, &notes)
}

// prepareCalls runs the prepare_tool_call hooks of mws over msg (specOf
// resolves a tool's spec for the hooks), appending their notes.
func prepareCalls(ctx context.Context, mws []Middleware, specOf func(string) tool.Spec, scope, taskID, runID string, msg *schema.Message, st *State, notesOut *[]MiddlewareNote) error {
	notes := *notesOut
	defer func() { *notesOut = notes }()
	for i, b := range msg.Content {
		if b.Type != schema.BlockToolUse {
			continue
		}
		c := &ToolCall{Scope: scope, TaskID: taskID, RunID: runID, CallID: b.ToolCallID, Spec: specOf(b.ToolName), Input: b.Input,
			State: st, notes: &notes, hook: "prepare_tool_call"}
		for _, m := range mws {
			h, ok := Unwrap(m).(PrepareToolCallHook)
			if !ok || !takesPart(m, "prepare_tool_call") {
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
	t, owner := bundledTool(e.middlewareFor(def), name)
	return t, owner != nil
}

// specIn is the spec of tool name for hooks of the chain mws: the
// registry's, else the one a middleware of mws bundles, else just the name
// (an unknown tool). Resolving against the chain at hand avoids rebuilding
// it per call.
func (e *Engine) specIn(mws []Middleware, name string) tool.Spec {
	if t, ok := e.tools.Get(name); ok {
		return t.Spec()
	}
	if t, owner := bundledTool(mws, name); owner != nil {
		return t.Spec()
	}
	return tool.Spec{Name: name}
}

// bundledTool is the tool name a middleware of mws bundles, and that
// middleware (nil = none).
func bundledTool(mws []Middleware, name string) (tool.Tool, Middleware) {
	for _, m := range mws {
		mt, ok := Unwrap(m).(MiddlewareTools)
		if !ok {
			continue
		}
		for _, t := range mt.Tools() {
			if t.Spec().Name == name {
				return t, m
			}
		}
	}
	return nil, nil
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

func runBeforeModel(ctx context.Context, mws []Middleware, c *ModelCall, firstTurn bool) {
	c.hook = "system_prompt"
	for _, m := range mws {
		mp, ok := Unwrap(m).(MiddlewarePrompt)
		if !ok || c.Request == nil || !takesPart(m, "system_prompt") {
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
			if c.finish != nil || c.calls != nil || c.failed != nil {
				return
			}
			if !takesPart(m, hook) {
				continue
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

// afterModel runs after_model hooks last to first on the response,
// stopping at the first fail-closed failure.
func (e *Engine) afterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) {
	runAfterModel(ctx, mws, c, msg)
}

func runAfterModel(ctx context.Context, mws []Middleware, c *ModelCall, msg *schema.Message) {
	c.hook = "after_model"
	for i := len(mws) - 1; i >= 0 && c.failed == nil; i-- {
		h, ok := Unwrap(mws[i]).(AfterModelHook)
		if !ok || !takesPart(mws[i], "after_model") {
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
		if !ok || !takesPart(mws[i], "after_agent") {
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

// guardRunner adapts the before/after_tool_call hooks of a chain into the
// engine's tool-guard pipeline (merged with Config.Hooks / DefinitionHooks).
type guardRunner struct {
	e   *Engine
	mws []Middleware
}

func (g guardRunner) call(ctx context.Context, toolName string, input json.RawMessage, runID, taskID string) *ToolCall {
	id, _ := ctx.Value(callIDKey{}).(string)
	return &ToolCall{RunID: runID, TaskID: taskID, CallID: id, Spec: g.e.specIn(g.mws, toolName), Input: input}
}

// callIDKey carries the tool call id to the guard hooks (the HookRunner
// interface predates it).
type callIDKey struct{}

func withCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, callIDKey{}, id)
}

func (g guardRunner) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome {
	return preGuards(ctx, g.mws, g.call(ctx, toolName, input, runID, taskID))
}

// preGuards runs the before_tool_call hooks of mws in order: the strictest
// decision wins, a deny stops the chain, a failing guard is a trace (and a
// deny when it fails closed).
func preGuards(ctx context.Context, mws []Middleware, c *ToolCall) hooks.PreOutcome {
	var out hooks.PreOutcome
	for _, m := range mws {
		h, ok := Unwrap(m).(BeforeToolCallHook)
		if !ok || !takesPart(m, "before_tool_call") {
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
	return postGuards(ctx, g.mws, g.call(ctx, toolName, input, runID, taskID), resText, isErr)
}

// postGuards runs the after_tool_call hooks of mws last to first over a
// result text; a failing guard withholds the result when it fails closed.
func postGuards(ctx context.Context, mws []Middleware, c *ToolCall, resText string, isErr bool) hooks.PostOutcome {
	var out hooks.PostOutcome
	text, changed := resText, false
	for i := len(mws) - 1; i >= 0; i-- {
		h, ok := Unwrap(mws[i]).(AfterToolCallHook)
		if !ok || !takesPart(mws[i], "after_tool_call") {
			continue
		}
		var o hooks.PostOutcome
		if err := protect(func() error { o = h.AfterToolCall(ctx, c, text, isErr || out.IsError); return nil }); err != nil {
			o = hooks.PostOutcome{Traces: []hooks.Trace{{Event: hooks.EventPostToolUse, Matcher: mws[i].Name(), Err: err.Error()}}}
			if failsClosed(mws[i], true) {
				withheld := "[result withheld: middleware " + mws[i].Name() + " failed: " + err.Error() + "]"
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

// wrapModel nests the wrap_model_call hooks around call. A panicking
// wrapper fails the call whatever its FailMode (it may already have
// called next, so skipping it is not an option).
func wrapModel(mws []Middleware, c *ModelCall, call ModelNext) ModelNext {
	next := call
	for i := len(mws) - 1; i >= 0; i-- {
		w, ok := Unwrap(mws[i]).(WrapModelCallHook)
		if !ok || !takesPart(mws[i], "wrap_model_call") {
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
	if _, m := bundledTool(mws, name); m != nil {
		return m.Name()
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
		if !ok || !takesPart(mws[i], "wrap_tool_call") {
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

// hasHook reports whether a middleware of mws takes part in one of hooks.
func hasHook(mws []Middleware, hooks ...string) bool {
	for _, m := range mws {
		for _, h := range hooks {
			if takesPart(m, h) {
				return true
			}
		}
	}
	return false
}

// logLint logs a chain's LintChain warnings, each once per engine.
func (e *Engine) logLint(warnings []string) {
	for _, w := range warnings {
		if _, dup := e.linted.LoadOrStore(w, true); !dup {
			e.log.Warn(w)
		}
	}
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

// plannedReply is the assistant reply standing in for a model call whose
// tool calls a middleware proposed (ModelCall.CallTools).
func plannedReply(calls []PlannedCall, now time.Time) *schema.Message {
	msg := &schema.Message{ID: id.New("msg"), Role: schema.RoleAssistant, StopReason: schema.StopToolUse, CreatedAt: now, Usage: &schema.Usage{Known: true}}
	for _, pc := range calls {
		msg.Content = append(msg.Content, schema.Block{Type: schema.BlockToolUse, ToolCallID: id.New("call"), ToolName: pc.Name, Input: pc.Input})
	}
	return msg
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
