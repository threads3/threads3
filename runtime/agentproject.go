// The agentkit loop's projection: each committed step written into the
// domain tables (messages, calls, events, run row, manifests), events
// published after commit, and agentkit middleware state carried between
// a task's runs.

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// taskStateScope keeps the channels of a task's agentkit middleware
// between its runs (one thread per run; agentkit middleware state is
// task-level like the runtime chain's), keyed <scope>/<task> → channel.
const taskStateScope = "agent-task-state"

// carriedChannels are the state channels the run's agentkit middleware
// declare (AgentMiddleware / DefinitionAgentMiddleware).
func (e *Engine) carriedChannels(def agent.Definition) []string {
	mws := e.agentMiddlewareFor(def)
	var out []string
	for _, m := range mws {
		if cp, ok := m.(agentkit.ChannelProvider); ok {
			for _, ch := range cp.Channels() {
				if !slices.Contains(out, ch.Name()) {
					out = append(out, ch.Name())
				}
			}
		}
	}
	return out
}

// loadTaskState returns the carried channel values of the run's task as
// writes seeding a new thread.
func (e *Engine) loadTaskState(ctx context.Context, run store.RunRecord) ([]kernel.Write, error) {
	names := e.carriedChannels(run.Definition)
	if len(names) == 0 {
		return nil, nil
	}
	var out []kernel.Write
	err := e.readTx(ctx, func(tx store.Tx) error {
		for _, n := range names {
			rec, err := tx.Kernel().KVGet(ctx, taskStateScope, run.Scope+"/"+run.TaskID, n)
			if schema.CodeOf(err) == schema.CodeNotFound {
				continue
			}
			if err != nil {
				return err
			}
			out = append(out, kernel.Write{Channel: n, Value: rec.Value})
		}
		return nil
	})
	return out, err
}

// saveTaskStateTx keeps the carried channels of a thread for the task's
// next run.
func (e *Engine) saveTaskStateTx(ctx context.Context, tx store.Tx, run store.RunRecord, s kernel.State) error {
	for _, n := range e.carriedChannels(run.Definition) {
		v, ok := s.Raw(n)
		if !ok {
			continue
		}
		if err := tx.Kernel().KVPut(ctx, &store.KVRecord{Scope: taskStateScope, Namespace: run.Scope + "/" + run.TaskID, Key: n,
			Value: v, Vector: json.RawMessage("null"), UpdatedAt: e.now()}); err != nil {
			return err
		}
	}
	return nil
}

// projectStep writes one agentkit step into the domain tables.
func (e *Engine) projectStep(ctx context.Context, tx store.Tx, c agentkit.Commit) error {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return errors.New("runtime: agentkit step without its run")
	}
	foldCompacted(&c)
	if e.cfg.EventSink != nil {
		// events reach the sink after the step commits (afterStep)
		buf := &[]schema.Event{}
		e.sinkPend.Store(tx, buf)
		defer e.sinkPend.Delete(tx)
		e.stepEvents.put(ar.runID, buf)
	}
	cur, err := tx.Runs().Get(ctx, ar.scope, ar.runID)
	if err != nil {
		return err
	}
	if cur.OwnerEpoch != e.epoch {
		return schema.Errorf(schema.CodeStateConflict, "run %s is owned by another engine", ar.runID)
	}
	if store.TerminalRun(cur.Status) {
		// finalized while the step ran (a cancel taken by another worker)
		return errCancelRequested
	}
	if cur.CancelRequested && c.Node != "tools" {
		// cancelled while the step ran: it is not recorded (a finished tool
		// call keeps its result)
		return errCancelRequested
	}
	before := cur
	if err := e.projectWritesTx(ctx, tx, ar, c); err != nil {
		return err
	}
	if c.Replaced {
		// a middleware rewrote the history: the new context starts after it
		next, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return err
		}
		if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventHistoryEdited,
			Data: eventData(map[string]any{"replaced_from_seq": cur.ContextStartSeq, "context_start_seq": next, "node": c.Node})}); err != nil {
			return err
		}
		cur.ContextStartSeq = next
	}
	if err := e.applySteeredTx(ctx, tx, ar, c.Steered); err != nil {
		return err
	}
	replyModel, replySeq, err := e.projectMessagesTx(ctx, tx, ar, &c, cur)
	if err != nil {
		return err
	}
	if c.Node == "tools" && c.Call != nil && c.Result != nil {
		if err := e.projectToolResultTx(ctx, tx, ar, &cur, c); err != nil {
			return err
		}
	}
	if ar.activity != nil {
		e.accActive(&cur, ar.activity)
	}
	if c.Node == "model" {
		if err := e.projectModelTurnTx(ctx, tx, ar, &cur, before, c, replyModel, replySeq); err != nil {
			return err
		}
	}
	cur.UpdatedAt = e.now()
	return e.updateRunTx(ctx, tx, &cur, before)
}

// foldCompacted: the engine already wrote the folded context; the thread
// only caught up (a model step keeps its reply).
func foldCompacted(c *agentkit.Commit) {
	for _, w := range c.Writes {
		if w.Channel == compacted.Name() {
			// the engine already wrote the folded context; the thread only
			// caught up (a model step keeps its reply)
			if c.Node == "model" && len(c.Messages) > 0 {
				c.Messages = c.Messages[len(c.Messages)-1:]
			} else {
				c.Messages = nil
			}
			c.Replaced = false
		}
	}
}

// projectWritesTx records the step's output nudge and tool state writes.
func (e *Engine) projectWritesTx(ctx context.Context, tx store.Tx, ar agentRun, c agentkit.Commit) error {
	for _, w := range c.Writes {
		switch w.Channel {
		case outputNudged.Name():
			var name string
			_ = json.Unmarshal(w.Value, &name)
			if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventOutputNudged,
				Data: eventData(struct {
					Tool string `json:"tool"`
				}{name})}); err != nil {
				return err
			}
			if hk := e.cfg.testHooks; hk != nil && hk.afterOutputNudge != nil {
				if err := hk.afterOutputNudge(); err != nil {
					return err
				}
			}
		case interpState.Name():
			if err := e.saveInterpStateTx(ctx, tx, ar.scope, ar.taskID, w.Value); err != nil {
				return err
			}
		}
	}
	return nil
}

// applySteeredTx marks the steer inputs the step consumed as applied.
func (e *Engine) applySteeredTx(ctx context.Context, tx store.Tx, ar agentRun, steered []string) error {
	for _, sid := range steered {
		inputID := strings.TrimPrefix(sid, steerMsgPrefix)
		if _, err := tx.Inputs().UpdateStatus(ctx, ar.scope, inputID, []string{store.InputAccepted}, store.InputApplied); err != nil {
			return err
		}
		if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventInputApplied,
			Data: eventData(inputData{InputID: inputID, Mode: store.InputSteer})}); err != nil {
			return err
		}
	}
	return nil
}

// projectMessagesTx stores the step's messages: input joining a stored
// message appends its new blocks, a tool result joins the shared result
// message; a model reply emits message.completed.
func (e *Engine) projectMessagesTx(ctx context.Context, tx store.Tx, ar agentRun, c *agentkit.Commit, cur store.RunRecord) (replyModel string, replySeq int64, err error) {
	var stored []store.MessageRecord
	if c.Node == "tools" && c.Call != nil {
		// results of one reply's calls share the user message after it
		// (only the last two messages matter)
		next, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return "", 0, err
		}
		if stored, err = e.msgs(tx).ListFrom(ctx, ar.scope, ar.runID, next-2); err != nil {
			return "", 0, err
		}
		if n := len(stored); n >= 2 && onlyResults(stored[n-1].Message) && proposes(stored[n-2].Message, c.Call.ID) && len(c.Messages) == 1 {
			if err := e.msgs(tx).AppendBlocks(ctx, ar.scope, ar.runID, stored[n-1].Seq, c.Messages[0].Content); err != nil {
				return "", 0, err
			}
			c.Messages = nil
		}
		stored = nil
	}
	if c.Node != "tools" && !c.Replaced {
		// input may join a message of the active context (the thread's).
		// A model reply is always new (agentkit renames a reused id), and
		// input joins the last messages: read the tail, and the whole
		// active context only for a message the tail does not have
		need := c.Messages
		if c.Node == "model" && len(need) > 0 {
			need = need[:len(need)-1]
		}
		if len(need) > 0 {
			next, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
			if err != nil {
				return "", 0, err
			}
			if stored, err = e.msgs(tx).ListFrom(ctx, ar.scope, ar.runID, max(cur.ContextStartSeq, next-4)); err != nil {
				return "", 0, err
			}
			missing := slices.ContainsFunc(need, func(m schema.Message) bool {
				return !slices.ContainsFunc(stored, func(r store.MessageRecord) bool { return r.Message.ID == m.ID })
			})
			if missing && next-4 > cur.ContextStartSeq {
				if stored, err = e.msgs(tx).ListFrom(ctx, ar.scope, ar.runID, cur.ContextStartSeq); err != nil {
					return "", 0, err
				}
			}
		}
	}
	for _, msg := range c.Messages {
		if i := slices.IndexFunc(stored, func(r store.MessageRecord) bool { return r.Message.ID == msg.ID }); i >= 0 {
			// input joined a stored message: append its new blocks
			if extra := msg.Content[min(len(stored[i].Message.Content), len(msg.Content)):]; len(extra) > 0 {
				if err := e.msgs(tx).AppendBlocks(ctx, ar.scope, ar.runID, stored[i].Seq, extra); err != nil {
					return "", 0, err
				}
			}
			continue
		}
		seq, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return "", 0, err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{RunID: ar.runID, Seq: seq, Message: msg}); err != nil {
			return "", 0, err
		}
		if c.Node == "model" && msg.Role == schema.RoleAssistant {
			replySeq = seq
			md := messageData{MessageID: msg.ID, Seq: seq, StopReason: msg.StopReason, Usage: msg.Usage}
			if tm, ok := e.turnMetas.take(ar.runID); ok {
				replyModel = tm.model
				md.Model, md.StartedAt, md.DurationMS = tm.model, tm.start.UTC().Format(time.RFC3339Nano), tm.duration.Milliseconds()
				md.FallbackFrom, md.FallbackReason = tm.fbFrom, tm.fbReason
			}
			if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMessageCompleted, Data: eventData(md)}); err != nil {
				return "", 0, err
			}
		}
	}
	return replyModel, replySeq, nil
}

// projectToolResultTx records a finished call (row, child usage, tool.completed).
func (e *Engine) projectToolResultTx(ctx context.Context, tx store.Tx, ar agentRun, cur *store.RunRecord, c agentkit.Commit) error {
	if err := e.recordCallTx(ctx, tx, *cur, *c.Call, *c.Result, c.Denied); err != nil {
		return err
	}
	if u := c.Result.Usage; u != nil {
		// a child run's usage (task) folds into this run
		cur.Usage.Add(u)
	}
	if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventToolCompleted,
		Data: eventData(toolData{CallID: c.Call.ID, Name: c.Call.Name, IsError: c.Result.IsError})}); err != nil {
		return err
	}
	return nil
}

// projectModelTurnTx accounts a model turn: usage (usage_unknown once),
// the turn counter, the middleware chain (first turn) and the manifest.
func (e *Engine) projectModelTurnTx(ctx context.Context, tx store.Tx, ar agentRun, cur *store.RunRecord, before store.RunRecord, c agentkit.Commit, replyModel string, replySeq int64) error {
	if c.Node == "model" {
		m := c.Messages[len(c.Messages)-1]
		cur.Usage.Add(m.Usage)
		if before.Usage.Known && !cur.Usage.Known {
			// token budgets cannot be checked while usage is unknown: say so
			// once, when the run's usage first becomes unknown
			if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventBudgetUpdated,
				Data: eventData(struct {
					UsageUnknown bool `json:"usage_unknown"`
				}{true})}); err != nil {
				return err
			}
		}
		cur.Turn++
		if cur.Turn == 1 {
			// committed with the first turn: exactly once per run
			if info, ok := e.chainInfoFor(cur.Definition); ok {
				e.logLint(info.Warnings)
				if err := e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMiddlewareChain, Data: eventData(info)}); err != nil {
					return err
				}
			}
		}
		// the context manifest of this model call
		if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{Scope: ar.scope, RunID: ar.runID, Turn: cur.Turn, Kind: "model",
			Model: replyModel, ContextStartSeq: cur.ContextStartSeq, LastSeq: replySeq - 1, MessageCount: int(max(0, replySeq-cur.ContextStartSeq)),
			ActualInputTokens: actualInput(m.Usage), StrategyVersion: compactStrategyVersion, CreatedAt: e.now()}); err != nil {
			return err
		}
	}
	return nil
}

// updateRunTx writes the step's changes to the run row; when a parallel
// step committed first (version conflict) it re-reads the row and applies
// the same deltas again (READ COMMITTED stores see the newer row).
func (e *Engine) updateRunTx(ctx context.Context, tx store.Tx, cur *store.RunRecord, before store.RunRecord) error {
	for try := 0; ; try++ {
		err := tx.Runs().Update(ctx, cur, cur.Version)
		if err == nil || schema.CodeOf(err) != schema.CodeStateConflict || try >= 5 {
			return err
		}
		fresh, gerr := tx.Runs().Get(ctx, cur.Scope, cur.ID)
		if gerr != nil {
			return gerr
		}
		if fresh.OwnerEpoch != e.epoch {
			return err
		}
		fresh.Turn += cur.Turn - before.Turn
		fresh.ActiveTime += cur.ActiveTime - before.ActiveTime
		fresh.Usage.InputTokens += cur.Usage.InputTokens - before.Usage.InputTokens
		fresh.Usage.OutputTokens += cur.Usage.OutputTokens - before.Usage.OutputTokens
		fresh.Usage.CacheReadTokens += cur.Usage.CacheReadTokens - before.Usage.CacheReadTokens
		fresh.Usage.CacheWriteTokens += cur.Usage.CacheWriteTokens - before.Usage.CacheWriteTokens
		fresh.Usage.ReasoningTokens += cur.Usage.ReasoningTokens - before.Usage.ReasoningTokens
		fresh.Usage.Known = fresh.Usage.Known && cur.Usage.Known
		if cur.ContextStartSeq != before.ContextStartSeq {
			fresh.ContextStartSeq = cur.ContextStartSeq
		}
		fresh.UpdatedAt = cur.UpdatedAt
		*cur = fresh
	}
}

// recordCallTx keeps the tool_calls row of a finished call (created here,
// or the approval row's call settled).
func (e *Engine) recordCallTx(ctx context.Context, tx store.Tx, run store.RunRecord, u agentkit.ToolUse, res tool.Result, denied bool) error {
	status := store.CallSucceeded
	if denied {
		status = store.CallDenied // policy, a hook or the reviewer refused it
	} else if res.IsError {
		status = store.CallFailed
	}
	call, err := tx.Calls().Get(ctx, run.Scope, u.ID)
	if err == nil {
		if call.Status == store.CallDenied {
			return nil // the reviewer's denial stays the record
		}
		call.Status, call.Result, call.UpdatedAt = status, &res, e.now()
		return tx.Calls().Update(ctx, &call)
	}
	if schema.CodeOf(err) != schema.CodeNotFound {
		return err
	}
	turn, idx, err := e.callPlace(ctx, tx, run, u.ID)
	if err != nil {
		return err
	}
	rec := store.CallRecord{Scope: run.Scope, RunID: run.ID, Turn: turn, Idx: idx, CallID: u.ID, Name: u.Name, Input: u.Input,
		ArgsHash: hashJSON(u.Input), Status: status, Attempt: 1, Result: &res, UpdatedAt: e.now()}
	if t, ok := e.toolFor(run.Definition, u.Name); ok {
		rec.Effect, rec.Idempotent = t.Spec().Effect, t.Spec().Idempotent
	}
	return tx.Calls().Insert(ctx, &rec)
}

// proposes reports whether m carries tool_use callID.
func proposes(m schema.Message, callID string) bool {
	return slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockToolUse && b.ToolCallID == callID })
}

// callPlace is a new call record's (turn, idx) key within its run: the
// run's turn and the call's position among the tool_use blocks of the
// stored assistant message proposing it (0 when none does); a call made
// from inside another recorded call (<call>-j<n>, js_eval code) goes to
// nestedTurn after the nested calls already recorded.
func (e *Engine) callPlace(ctx context.Context, tx store.Tx, run store.RunRecord, callID string) (turn, idx int, err error) {
	// the proposing reply is in the active context, nearly always one of
	// its last messages (the reply, or the reply before its results): look
	// there first, then in the whole active context
	next, err := e.msgs(tx).NextSeq(ctx, run.Scope, run.ID)
	if err != nil {
		return 0, 0, err
	}
	for _, from := range []int64{max(run.ContextStartSeq, next-4), run.ContextStartSeq} {
		msgs, err := e.msgs(tx).ListFrom(ctx, run.Scope, run.ID, from)
		if err != nil {
			return 0, 0, err
		}
		for i := len(msgs) - 1; i >= 0; i-- {
			n := 0
			for _, b := range msgs[i].Message.Content {
				if b.Type != schema.BlockToolUse {
					continue
				}
				if b.ToolCallID == callID {
					return run.Turn, n, nil
				}
				n++
			}
		}
		if from == run.ContextStartSeq {
			break
		}
	}
	if !strings.Contains(callID, "-j") {
		return run.Turn, 0, nil
	}
	calls, err := tx.Calls().ListByRun(ctx, run.Scope, run.ID)
	if err != nil {
		return 0, 0, err
	}
	nested := false
	for _, c := range calls {
		if strings.HasPrefix(callID, c.CallID+"-j") {
			nested = true
		}
		if c.Turn == nestedTurn && c.Idx >= idx {
			idx = c.Idx + 1
		}
	}
	if !nested {
		return run.Turn, 0, nil
	}
	return nestedTurn, idx, nil
}

// afterStep runs once a step committed: the sink gets its events and
// watchers see them at once.
func (e *Engine) afterStep(ctx context.Context, _ agentkit.Commit) {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return
	}
	if buf, ok := e.stepEvents.take(ar.runID); ok {
		for _, ev := range *buf {
			e.cfg.EventSink(ev.Scope, ev)
		}
	}
	e.publishRunEvents(ar.scope, ar.runID)
}
