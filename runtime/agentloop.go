package runtime

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// The agent turn loop on agentkit (design 23 R4, behind
// Config.AgentkitLoop while it reaches parity): one agentkit thread per
// run, checkpointed in the engine store (scope "kernel-agent"); every
// model and tool step is projected into the domain tables (messages,
// events, the run's turn) in the transaction that records the step
// (agentkit.WithCommit), so APIs and UIs read the same rows as before.

// agentRun identifies the run an agentkit step belongs to (run-time
// context of the invocation).
type agentRun struct{ scope, taskID, runID string }

const agentSaverScope = "kernel-agent"

// agentFor builds the agentkit agent of a run's definition.
func (e *Engine) agentFor(run store.RunRecord) (*agentkit.Agent, error) {
	def := run.Definition
	m, err := e.resolveModel(def.Model)
	if err != nil {
		return nil, err
	}
	var tools []tool.Tool
	for _, n := range def.Tools {
		if t, ok := e.tools.Get(n); ok {
			tools = append(tools, t)
		}
	}
	mws := []agentkit.Middleware{prebuilt.Policy(prebuilt.PolicyConfig{Policy: def.Policy})}
	if hr := e.hooksFor(def); hr != nil {
		mws = append(mws, prebuilt.Hooks(hr, e.cfg.Workdir))
	}
	b := def.Budget
	mws = append(mws, prebuilt.Budget(prebuilt.BudgetConfig{MaxTurns: b.MaxTurns, MaxInputTokens: int(b.MaxInputTokens),
		MaxOutputTokens: int(b.MaxOutputTokens), MaxDuration: b.MaxActiveTime}))
	return agentkit.New(m, agentkit.WithName(def.Name), agentkit.WithSystemPrompt(e.systemPrompt(run)), agentkit.WithTools(tools...),
		agentkit.WithMiddleware(mws...), agentkit.WithMaxSteps(1<<20),
		agentkit.WithCheckpointer(storesaver.New(e.store, agentSaverScope, storesaver.WithoutLeases())),
		agentkit.WithModelSettings(agentkit.ModelSettings{MaxOutputTokens: def.MaxOutputTokens, Temperature: def.Temperature,
			TopP: def.TopP, Stop: def.Stop, Thinking: def.Thinking}),
		agentkit.WithCommit(e.projectStep))
}

// projectStep writes one agentkit step into the domain tables.
func (e *Engine) projectStep(ctx context.Context, tx store.Tx, c agentkit.Commit) error {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return errors.New("runtime: agentkit step without its run")
	}
	cur, err := tx.Runs().Get(ctx, ar.scope, ar.runID)
	if err != nil {
		return err
	}
	if cur.OwnerEpoch != e.epoch {
		return schema.Errorf(schema.CodeStateConflict, "run %s is owned by another engine", ar.runID)
	}
	for _, msg := range c.Messages {
		seq, err := e.msgs(tx).NextSeq(ctx, ar.scope, ar.runID)
		if err != nil {
			return err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{RunID: ar.runID, Seq: seq, Message: msg}); err != nil {
			return err
		}
		if c.Node == "model" {
			e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMessageCompleted,
				Data: eventData(messageData{MessageID: msg.ID, Seq: seq, StopReason: msg.StopReason, Usage: msg.Usage})})
		}
	}
	if c.Node == "tools" && c.Call != nil && c.Result != nil {
		e.appendEventTx(tx, &schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventToolCompleted,
			Data: eventData(toolData{CallID: c.Call.ID, Name: c.Call.Name, IsError: c.Result.IsError})})
	}
	if c.Node == "model" {
		if m := c.Messages[0]; m.Usage != nil {
			cur.Usage.InputTokens += m.Usage.InputTokens
			cur.Usage.OutputTokens += m.Usage.OutputTokens
			cur.Usage.CacheReadTokens += m.Usage.CacheReadTokens
			cur.Usage.CacheWriteTokens += m.Usage.CacheWriteTokens
			cur.Usage.ReasoningTokens += m.Usage.ReasoningTokens
		}
		cur.Turn++
	}
	cur.UpdatedAt = e.now()
	return tx.Runs().Update(ctx, &cur, cur.Version)
}

// agentkitWorker drives a claimed agent run on its agentkit thread.
func (e *Engine) agentkitWorker(ctx context.Context, scope, runID string) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if run, err = tx.Runs().Get(ctx, scope, runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, scope, runID)
		return err
	}); err != nil {
		e.log.Error("agentkit worker read", "run", runID, "err", err)
		return
	}
	a, err := e.agentFor(run)
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	thread := scope + "/" + runID
	in := agentkit.Continue()
	if _, err := a.State(ctx, thread); errors.Is(err, kernel.ErrNoThread) {
		// a new thread starts from the run's active context in the tables
		var hist []schema.Message
		for _, mr := range msgs {
			if mr.Seq >= run.ContextStartSeq {
				hist = append(hist, mr.Message)
			}
		}
		in = kernel.Values(agentkit.Messages.Set(hist))
	}
	start := e.now()
	res, err := a.Invoke(ctx, thread, in, agentkit.WithContext(agentRun{scope: scope, taskID: run.TaskID, runID: runID}))
	if e.ctx.Err() != nil {
		return // closing: the run stays for recovery
	}
	if err != nil {
		if ctx.Err() != nil {
			e.cancelRun(scope, runID)
			return
		}
		e.failRun(scope, runID, err)
		return
	}
	var fx finalizeEffects
	err = e.transact(ctx, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		cur.ActiveTime += time.Since(start)
		if res.Interrupted() {
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitApproval, fmt.Sprintf("%d call(s) await approval", len(res.Interrupts)))
			cur.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &cur, cur.Version)
		}
		return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded, res.Text(), nil, &fx)
	})
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
}
