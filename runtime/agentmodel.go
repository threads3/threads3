package runtime

import (
	"context"
	"fmt"
	"io"
	"slices"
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
// message.delta events and model-io capture (callChain).
type engineModel struct {
	e       *Engine
	def     agent.Definition
	primary model.Model
	// routed names a model a middleware routed the call to (UseModel): it
	// leads the chain
	routed string
}

func (m *engineModel) Info() model.Info                 { return m.primary.Info() }
func (m *engineModel) Capabilities() model.Capabilities { return m.primary.Capabilities() }

func (m *engineModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	e, def := m.e, m.def
	ar, _ := kernel.ContextAs[agentRun](ctx)
	req = m.requestEdits(ctx, ar, req)
	names := append([]string{def.Model}, def.FallbackModels...)
	if m.routed != "" && m.routed != def.Model {
		names = append([]string{m.routed}, slices.DeleteFunc(names, func(n string) bool { return n == m.routed })...)
	}
	ioCtx, capt := e.modelIOCapture(ctx, def)
	start := e.now()
	res, err := e.callChain(ioCtx, req, chainCall{names: names, primary: m.primary, onRefusal: def.OnRefusal,
		onDelta: func(ev model.StreamEvent) {
			e.publishEvent(&schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID,
				Type: schema.EventMessageDelta, Provisional: true, Data: eventData(ev)})
		},
		onFallback: func(from, to, reason string) { e.recordFallback(ar.scope, ar.taskID, ar.runID, from, to, reason) }})
	info := res.used.Info()
	e.saveModelIO(ar.scope, ar.taskID, ar.runID, "turn", "", info.Provider+"/"+info.Model, capt)
	if err != nil {
		return nil, err
	}
	msg := res.msg
	// empty, malformed, duplicated or already taken call ids are replaced
	// before the reply is stored
	if err := e.readTx(ctx, func(tx store.Tx) error { return e.normalizeToolUseIDs(ctx, tx, msg) }); err != nil {
		return nil, err
	}
	tm := turnMeta{model: info.Provider + "/" + info.Model, start: start, duration: e.now().Sub(start)}
	if res.usedName != names[0] {
		tm.fbFrom, tm.fbReason = names[0], res.reason
	}
	e.turnMetas.put(ar.runID, tm)
	return &doneStream{msg: msg}, nil
}

// requestEdits applies the engine's request-only adjustments to a copy of
// req: stall notes on repeated tool results, the near-budget
// nudge, the structured-output nudge and the model profiles. All are
// derived from history, so recovery sends the same request.
func (m *engineModel) requestEdits(ctx context.Context, ar agentRun, req *model.Request) *model.Request {
	cp := *req
	// the edits below copy the message list only when they change it
	pr := m.e.cfg.Prompts
	cp.Messages = markRepeatedToolResults(cp.Messages, prompt(pr.Repeated, repeatedNote))
	var run store.RunRecord
	if err := m.e.readTx(ctx, func(tx store.Tx) (err error) { run, err = tx.Runs().Get(ctx, ar.scope, ar.runID); return }); err == nil {
		cp.Messages = appendBudgetNudge(cp.Messages, m.def.Budget.MaxTurns, run.Turn, prompt(pr.TurnBudget, turnBudgetNote))
	}
	if o, note := m.def.Output, prompt(pr.OutputReminder, outputReminderNote); o != nil && note != "" {
		if n := len(cp.Messages); n > 0 && cp.Messages[n-1].Role == schema.RoleAssistant && !hasToolUse(&cp.Messages[n-1]) {
			cp.Messages = append(slices.Clip(cp.Messages), schema.Message{Role: schema.RoleUser, CreatedAt: m.e.now(),
				Content: []schema.Block{{Type: schema.BlockText, Text: fmt.Sprintf(note, o.Name)}}})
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
	res, _, pause := t.e.runTool(ctx, ar.taskID, ar.scope, t.def, rt, rec, rec.Attempt)
	if pause != nil {
		// a call the tool made waits for a person (js_eval's bridged
		// calls): the thread pauses, the call stays dispatching and runs
		// again once answered
		return tool.Result{}, pause
	}
	if t.e.ctx.Err() != nil || ctx.Err() != nil {
		// stopped mid-call (engine closing, run cancelled): the outcome is
		// not recorded; the call stays dispatching for recovery to decide
		return tool.Result{}, context.Canceled
	}
	if res == nil {
		return tool.TextResult("tool returned no result", true), nil
	}
	// oversized output goes to the blob store; its refs register with the
	// stored outcome below
	refs := t.e.offloadResult(ctx, res)
	if t.e.cfg.Blobs != nil {
		res.Content = t.e.offloadBlocks(ctx, res.Content)
	}
	// a read-only or idempotent call of the step (not one nested in it) is
	// safe to run again — recovery retries a dispatching one — so its
	// outcome is recorded by the step's projection alone (recordCallTx),
	// one transaction less per call
	spec := rt.Spec()
	if cur, ok := agentkit.CurrentToolCall(ctx); ok && cur == c.CallID && len(refs) == 0 &&
		(spec.Effect == tool.EffectReadOnly || spec.Idempotent) {
		return *res, nil
	}
	// otherwise the outcome is durable before the step commits: a step that
	// has to run again answers from the record (toolGuard) instead of
	// executing the call twice
	status := store.CallSucceeded
	if res.IsError {
		status = store.CallFailed
	}
	if err := t.e.transactRetry(context.WithoutCancel(ctx), func() {}, func(tx store.Tx) error {
		for _, ref := range refs {
			if err := tx.BlobRefs().Register(ctx, ar.scope, ar.runID, ref); err != nil {
				return err
			}
		}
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
			turn, idx, ierr := e.callPlace(ctx, tx, run, c.CallID)
			if ierr != nil {
				return ierr
			}
			rec = store.CallRecord{Scope: ar.scope, RunID: ar.runID, Turn: turn, Idx: idx, CallID: c.CallID, Name: spec.Name,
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
		return e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventToolStarted,
			Data: eventData(toolData{CallID: rec.CallID, Name: rec.Name, Idx: rec.Idx, Attempt: rec.Attempt})})
	})
	return rec, err
}
