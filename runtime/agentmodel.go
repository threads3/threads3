package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// engineModel is the model the agentkit loop calls (design 23 R4): the
// definition's primary plus its fallback chain with the engine's retry
// policy, capability-gap skips, refusal fallback / OnRefusal, provisional
// message.delta events and model-io capture — callTurn's model call.
type engineModel struct {
	e       *Engine
	def     agent.Definition
	primary model.Model
	// routed names a model a middleware routed the call to (UseModel): it
	// leads the chain
	routed string
}

func (m engineModel) Info() model.Info                 { return m.primary.Info() }
func (m engineModel) Capabilities() model.Capabilities { return m.primary.Capabilities() }

func (m engineModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	e, def := m.e, m.def
	ar, _ := kernel.ContextAs[agentRun](ctx)
	req = m.requestEdits(ctx, ar, req)
	type candidate struct {
		name string
		m    model.Model
		skip string
	}
	names := append([]string{def.Model}, def.FallbackModels...)
	if m.routed != "" && m.routed != def.Model {
		names = append([]string{m.routed}, slices.DeleteFunc(names, func(n string) bool { return n == m.routed })...)
	}
	var cands []candidate
	for i, n := range names {
		cm := m.primary
		if i > 0 {
			var err error
			if cm, err = e.resolveModel(n); err != nil {
				cands = append(cands, candidate{name: n, skip: err.Error()})
				continue
			}
		}
		skip := ""
		if i > 0 {
			skip = capabilityGap(cm, req, 0)
		}
		cands = append(cands, candidate{name: n, m: cm, skip: skip})
	}
	later := func(i int) bool {
		for _, c := range cands[i+1:] {
			if c.skip == "" {
				return true
			}
		}
		return false
	}
	ioCtx, capt := e.modelIOCapture(ctx, def)
	used := m.primary
	defer func() {
		info := used.Info()
		e.saveModelIO(ar.scope, ar.taskID, ar.runID, "turn", "", info.Provider+"/"+info.Model, capt)
	}()
	var msg *schema.Message
	var callErr error
	var lastFailed, reason string
	streamed := false
	start := e.now()
	usedName := def.Model
	for i, c := range cands {
		if c.skip != "" {
			lastFailed, reason = c.name, c.skip
			continue
		}
		if i > 0 {
			e.recordEvent(&schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventModelFallback,
				Data: eventData(struct {
					From   string `json:"from"`
					To     string `json:"to"`
					Reason string `json:"reason"`
				}{lastFailed, c.name, reason})})
		}
		var got *schema.Message
		callErr = model.Retry(ioCtx, e.retryCfg, func(ctx context.Context) error {
			st, err := c.m.Stream(ctx, req)
			if err != nil {
				return err
			}
			got, err = model.Collect(st, func(ev model.StreamEvent) {
				streamed = true
				e.publishEvent(&schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID,
					Type: schema.EventMessageDelta, Provisional: true, Data: eventData(ev)})
			})
			return err
		})
		if callErr == nil {
			msg, used, usedName = got, c.m, c.name
			if got != nil && got.StopReason == schema.StopRefusal && later(i) {
				lastFailed, reason = c.name, "model refused"
				continue
			}
			break
		}
		if streamed || !fallbackable(callErr) {
			break
		}
		lastFailed, reason = c.name, callErr.Error()
	}
	if msg != nil && msg.StopReason == schema.StopRefusal && def.OnRefusal == "fail" {
		return nil, refusalErr(msg)
	}
	if msg == nil {
		if callErr == nil {
			callErr = schema.Errorf(schema.CodeInvalidOutput, "model returned no message")
		}
		return nil, callErr
	}
	// empty, malformed, duplicated or already taken call ids are replaced
	// before the reply is stored
	if err := e.readTx(ctx, func(tx store.Tx) error { return e.normalizeToolUseIDs(ctx, tx, msg) }); err != nil {
		return nil, err
	}
	tm := turnMeta{model: used.Info().Provider + "/" + used.Info().Model, start: start, duration: e.now().Sub(start)}
	if usedName != names[0] {
		tm.fbFrom, tm.fbReason = names[0], reason
	}
	turnMetas.Store(ar.runID, tm)
	return &doneStream{msg: msg}, nil
}

// requestEdits applies the engine's request-only adjustments to a copy of
// req (callTurn's): stall notes on repeated tool results, the near-budget
// nudge, the structured-output nudge and the model profiles. All are
// derived from history, so recovery sends the same request.
func (m engineModel) requestEdits(ctx context.Context, ar agentRun, req *model.Request) *model.Request {
	cp := *req
	cp.Messages = make([]schema.Message, len(req.Messages))
	for i, msg := range req.Messages {
		msg.Content = append([]schema.Block(nil), msg.Content...)
		cp.Messages[i] = msg
	}
	markRepeatedToolResults(cp.Messages)
	var run store.RunRecord
	if err := m.e.readTx(ctx, func(tx store.Tx) (err error) { run, err = tx.Runs().Get(ctx, ar.scope, ar.runID); return }); err == nil {
		appendBudgetNudge(cp.Messages, m.def.Budget.MaxTurns, run.Turn)
	}
	if o := m.def.Output; o != nil {
		if n := len(cp.Messages); n > 0 && cp.Messages[n-1].Role == schema.RoleAssistant && !hasToolUse(&cp.Messages[n-1]) {
			cp.Messages = append(cp.Messages, schema.Message{Role: schema.RoleUser, CreatedAt: m.e.now(),
				Content: []schema.Block{{Type: schema.BlockText, Text: "[threads3] Call " + o.Name + " with your final answer."}}})
		}
	}
	// ProviderStrategy: a structured-output model with no other tool gets a
	// response format instead of the final-answer tool
	if o := m.def.Output; o != nil && m.primary.Capabilities().StructuredOutput && len(cp.Tools) == 1 && cp.Tools[0].Name == o.Name {
		cp.Tools, cp.ToolChoice = nil, ""
		cp.ResponseFormat = &model.ResponseFormat{Name: o.Name, Schema: o.Schema}
	}
	applyProfiles(m.e.cfg.ModelProfiles, m.primary, &cp)
	return &cp
}

// turnMeta is what message.completed reports about a run's latest model
// call (one call at a time per run), taken by projectStep.
type turnMeta struct {
	model, fbFrom, fbReason string
	start                   time.Time
	duration                time.Duration
}

var turnMetas sync.Map // run id → turnMeta

// doneStream replays a collected message as its message_done event.
type doneStream struct {
	msg  *schema.Message
	sent bool
}

func (s *doneStream) Recv() (model.StreamEvent, error) {
	if s.sent {
		return model.StreamEvent{}, io.EOF
	}
	s.sent = true
	return model.StreamEvent{Type: model.EventMessageDone, Message: s.msg}, nil
}

func (s *doneStream) Close() error { return nil }

// engineTool runs a registry tool through the engine's runTool on the
// agentkit loop: timeouts, hidden state paths, sandbox, workdir, remote
// environments, process leases, tool events and panic recovery are the
// engine's own. The tool is resolved by name at every use, so tools
// registered or removed while a run is live take effect at once.
type engineTool struct {
	e    *Engine
	def  agent.Definition
	name string
}

func (t engineTool) Spec() tool.Spec {
	if rt, ok := t.e.toolFor(t.def, t.name); ok {
		return rt.Spec()
	}
	return tool.Spec{Name: t.name}
}

func (t engineTool) registered() bool { _, ok := t.e.toolFor(t.def, t.name); return ok }

func (t engineTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	rt, ok := t.e.toolFor(t.def, t.name)
	if !ok {
		return *errResult(fmt.Sprintf("unknown tool %q", t.name)), nil
	}
	ar, _ := kernel.ContextAs[agentRun](ctx)
	rec, err := t.e.markDispatching(ctx, ar, c, rt.Spec())
	if err != nil {
		return tool.Result{}, err
	}
	// crash-simulation hook (tests): a killed engine leaves the call
	// dispatching for recovery to decide
	if h := t.e.cfg.testHooks; h != nil && h.afterDispatching != nil {
		h.afterDispatching(ar.runID, c.CallID)
	}
	if ctx.Err() != nil || t.e.ctx.Err() != nil {
		return tool.Result{}, context.Cause(ctx)
	}
	res, _ := t.e.runTool(ctx, ar.taskID, ar.scope, t.def, rt, rec, rec.Attempt)
	if _, parked := interpSuspended.LoadAndDelete(callStateKey(c.CallID, rec.Attempt)); parked {
		// js_eval waits for a nested approval (parkInterpTx): the thread
		// pauses; once the approvals are settled the call runs again and
		// earlier nested calls answer from their records
		// earlier pauses of this call were answered (their resume values
		// are consumed in order); the next one pauses the thread
		for i := 0; i < 1000; i++ {
			if _, err := kernel.InterruptAs[bool](ctx, map[string]string{"interp_suspended": c.CallID}); err != nil {
				return tool.Result{}, err
			}
		}
		return tool.Result{}, errors.New("runtime: js_eval suspended too often")
	}
	if t.e.ctx.Err() != nil || ctx.Err() != nil {
		// stopped mid-call (engine closing, run cancelled): the outcome is
		// not recorded; the call stays dispatching for recovery to decide
		return tool.Result{}, context.Canceled
	}
	// state written by wrap_tool_call middleware and the tool commits with
	// the step (projected as middleware.state events)
	if v, ok := callState.LoadAndDelete(callStateKey(c.CallID, 1)); ok {
		agentkit.ToolWrites(ctx, mwState.Set(v.([]StateWrite)))
	}
	if res == nil {
		return tool.TextResult("tool returned no result", true), nil
	}
	// oversized output goes to the blob store before the step commits; the
	// refs register in the step's transaction (recordCallTx)
	if refs := t.e.offloadResult(ctx, res); len(refs) > 0 {
		resultRefs.Store(c.CallID, refs)
	}
	if t.e.cfg.Blobs != nil {
		res.Content = t.e.offloadBlocks(ctx, res.Content)
	}
	// the outcome is durable before the step commits: a step that has to
	// run again answers from the record (toolGuard) instead of executing
	// the call twice
	status := store.CallSucceeded
	if res.IsError {
		status = store.CallFailed
	}
	if err := t.e.transactRetry(context.WithoutCancel(ctx), func() {}, func(tx store.Tx) error {
		_, err := tx.Calls().SaveResult(ctx, ar.scope, c.CallID, rec.Attempt, res, status, "")
		return err
	}); err != nil {
		return tool.Result{}, err
	}
	return *res, nil
}

// markDispatching records the call as dispatching (attempt + 1) with a
// tool.started event before it executes, so recovery can tell a call
// that may have taken effect (the engine's executeOne).
func (e *Engine) markDispatching(ctx context.Context, ar agentRun, c tool.Call, spec tool.Spec) (store.CallRecord, error) {
	var rec store.CallRecord
	err := e.transactRetry(ctx, func() { rec = store.CallRecord{} }, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, ar.scope, ar.runID)
		if err != nil {
			return err
		}
		cur, err := tx.Calls().Get(ctx, ar.scope, c.CallID)
		switch {
		case err == nil:
			rec = cur
		case schema.CodeOf(err) == schema.CodeNotFound:
			idx, ierr := e.callIdx(ctx, tx, ar.scope, ar.runID, c.CallID)
			if ierr != nil {
				return ierr
			}
			rec = store.CallRecord{Scope: ar.scope, RunID: ar.runID, Turn: run.Turn, Idx: idx, CallID: c.CallID, Name: spec.Name,
				Input: c.Input, ArgsHash: hashJSON(c.Input), Effect: spec.Effect, Idempotent: spec.Idempotent, Status: store.CallPrepared}
			if err := tx.Calls().Insert(ctx, &rec); err != nil {
				return err
			}
		default:
			return err
		}
		rec.Status, rec.Input = store.CallDispatching, c.Input
		rec.Attempt++
		rec.UpdatedAt = e.now()
		if err := tx.Calls().Update(ctx, &rec); err != nil {
			return err
		}
		e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventToolStarted,
			Data: eventData(toolData{CallID: rec.CallID, Name: rec.Name, Idx: rec.Idx, Attempt: rec.Attempt})})
		return nil
	})
	return rec, err
}

// resultRefs holds the blob refs of a call's offloaded output until its
// step is projected.
var resultRefs sync.Map // call id → []string
