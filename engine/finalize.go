// Run finalization: terminal status, events, child cancellation and
// the post-commit effects.

package engine

import (
	"context"

	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// finalizeEffects collects the post-commit follow-ups a finalize
// transaction produced: in-flight child runs to cancel and process
// leases the OS side must still reap (the record is already marked
// killed/lost inside the tx).
type finalizeEffects struct {
	cancelRuns []string
	procs      []store.ResourceRecord
	// wake: a parent may have been re-queued (wakeParentTx)
	wake bool
	// stop runs the run's Stop lifecycle hook post-commit.
	stop *store.RunRecord
}

// applyFinalizeEffects performs the post-commit half of finalizeTx:
// kill the OS processes behind the marked leases and cancel in-flight
// child workers. Idempotent and best-effort.
func (e *Engine) applyFinalizeEffects(fx *finalizeEffects) {
	if fx == nil {
		return
	}
	if run := fx.stop; run != nil {
		e.runLifecycle(context.Background(), hooks.EventStop,
			hooks.Input{RunID: run.ID, TaskID: run.TaskID, Workdir: run.Definition.Workdir, Status: string(run.Status)})
	}
	if fx.wake {
		defer e.notify()
	}
	for _, rec := range fx.procs {
		if e.procs != nil {
			e.procs.reap(rec)
		}
	}
	for _, rid := range fx.cancelRuns {
		e.cancelWork(rid)
	}
	if len(fx.cancelRuns) > 0 {
		e.notify()
	}
}

// finalizeTx commits a terminal status: the run moves through draining to
// its outcome; on success the task's oldest queued enqueue is claimed into
// the next run, on failure/cancel the task is held.
//
// It also propagates cancellation to non-terminal child runs (queued or
// waiting children finalize inline as cancelled; running children are
// re-queued with CancelRequested so their worker finalizes them) and
// marks the run's running process leases killed — the OS-level reap and
// child cancelWork happen post-commit via fx.
func (e *Engine) finalizeTx(ctx context.Context, tx store.Tx, run *store.RunRecord, outcome, result string, errInfo *store.ErrorInfo, fx *finalizeEffects) error {
	if err := e.setStatusTx(tx, run, store.RunDraining, "", ""); err != nil {
		return err
	}
	run.CancelRequested = false
	run.Status = outcome
	fx.stop = run
	run.Result = result
	run.Error = errInfo
	fin := e.now()
	run.FinishedAt = &fin
	run.UpdatedAt = fin
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventRunStateChanged,
		Data: eventData(stateChangedData{From: store.RunDraining, To: outcome}),
	}); err !=

		// Commit the terminal status first: the partial unique index on active
		// runs must see this run as finished before claiming the next input.
		nil {
		return err
	}

	if err := tx.Runs().Update(ctx, run, run.Version); err != nil {
		return err
	}
	// the run's kernel threads die with it: the agentkit thread, or the
	// workflow thread with its nested branch / subgraph / map threads (the
	// run view keeps steps and the graph checkpoint in the domain tables)
	thread := run.Scope + "/" + run.ID
	if run.Definition.Graph == "" {
		if err := tx.Kernel().DeleteThread(ctx, agentSaverScope, thread); err != nil {
			return err
		}
		for _, scope := range append([]string{deepScope}, e.cfg.SubThreadScopes...) {
			if err := tx.Kernel().DeleteThreadTree(ctx, scope, thread+"/task"); err != nil {
				return err
			}
		}
	} else if err := tx.Kernel().DeleteThreadTree(ctx, wfSaverScope, thread); err != nil {
		return err
	}

	// A graph run that ends leaves no step running or waiting: whatever was
	// in flight (or parked on an interrupt) is closed as cancelled.
	if run.Definition.Graph != "" {
		if err := e.closeGraphStepsTx(ctx, tx, *run, outcome); err != nil {
			return err
		}
	}

	if outcome == store.RunSucceeded {
		if _, err := e.claimEnqueueTx(ctx, tx, run.Scope, run.TaskID, nil); err != nil {
			return err
		}
	} else {
		if err := tx.Tasks().SetDispatchPolicy(ctx, run.Scope, run.TaskID,
			store.DispatchHeld); err != nil && schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
	}

	var cleanup cleanupData
	// Release the run's process leases: running ones are marked killed;
	// the OS-side reap is deferred to fx because it must not block the
	// transaction.
	if procs, err := tx.Resources().ListByRun(ctx, run.Scope, run.ID,
		[]string{store.ResourceRunning}); err != nil {
		return err
	} else {
		for i := range procs {
			procs[i].Status = store.ResourceKilled
			procs[i].UpdatedAt = fin
			if err := tx.Resources().Update(ctx, &procs[i]); err != nil {
				return err
			}
			if fx != nil {
				fx.procs = append(fx.procs, procs[i])
			}
			cleanup.Killed++
		}
	}

	// Propagate cancellation to the run's children: a parent entering a
	// terminal state takes its still-active children down with it.
	if children, err := tx.Runs().ListChildren(ctx, run.Scope, run.ID); err != nil {
		return err
	} else {
		for i := range children {
			ch := children[i]
			if store.TerminalRun(ch.Status) {
				continue
			}
			ch.CancelRequested = true
			switch ch.Status {
			case store.RunQueued, store.RunWaiting:
				// No worker is holding it: finalize inline (recursive —
				// its own children and leases fold into the same tx).
				if err := e.finalizeTx(ctx, tx, &ch,
					store.RunCancelled, "", nil, fx); err != nil {
					return err
				}
			default:
				// Running: the worker finalizes at the next boundary
				// after its ctx is cancelled post-commit; re-queue so a
				// re-claim also finalizes it if the worker left.
				ch.Status = store.RunQueued
				ch.UpdatedAt = fin
				if err := tx.Runs().Update(ctx, &ch, ch.Version); err != nil {
					return err
				}
				if fx != nil {
					fx.cancelRuns = append(fx.cancelRuns, ch.ID)
				}
			}
		}
	}

	// a parent waiting for its background sub-agents resumes after the last
	if err := e.wakeParentTx(ctx, tx, run); err != nil {
		return err
	}
	if fx != nil {
		fx.wake = true
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventRunFinished,
		Data: eventData(runFinishedData{Status: outcome, Result: result,
			Output: run.Output,
			Error:  errInfo, Usage: run.Usage, Cleanup: cleanup}),
	}); err != nil {
		return err

		// closeGraphStepsTx marks every step of a finished graph run that is still
		// running or waiting (top level and nested) as cancelled and emits the same
		// per-step event a completed step does, so watchers update.
	}
	return nil
}

func (e *Engine) closeGraphStepsTx(ctx context.Context, tx store.Tx, run store.RunRecord, outcome string) error {
	steps, err := tx.Graph().ListSteps(ctx, run.Scope, run.ID)
	if err != nil {
		return err
	}
	reason := "run ended"
	if outcome == store.RunCancelled {
		reason = "run cancelled"
	}
	fin := e.now()
	for i := range steps {
		st := steps[i]
		if st.Status != store.GraphStepRunning && st.Status != store.GraphStepWaiting {
			continue
		}
		st.Status = store.GraphStepCancelled
		st.Error = reason
		st.FinishedAt = &fin
		if err := tx.Graph().UpdateStep(ctx, &st); err != nil {
			return err
		}
		if err := e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
			Node: st.Node, StepKey: st.StepKey, Branch: st.Branch,
			Status: store.GraphStepCancelled, Error: reason}); err != nil {
			return err
		}
	}
	return nil
}
