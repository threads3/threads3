package runtime

import (
	"context"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// submitMultitask applies SubmitRequest.Multitask when the task has an
// active run (design 21 T1, LangGraph double texting). handled=false: no
// active run (or a plain strategy) — Submit continues normally.
func (e *Engine) submitMultitask(ctx context.Context, req SubmitRequest) (RunRef, bool, error) {
	switch req.Multitask {
	case MultitaskEnqueue, MultitaskSteer, MultitaskInterrupt, MultitaskRollback:
	default:
		return RunRef{}, true, schema.Errorf(schema.CodeInvalidInput, "submit: unknown multitask strategy %q", req.Multitask)
	}
	if req.TaskID == "" || req.Fork != nil {
		return RunRef{}, false, nil
	}
	scope := ScopeOf(ctx)
	var active store.RunRecord
	busy, done := false, false
	if err := e.readTx(ctx, func(tx store.Tx) error {
		// a retried request was already applied: answer it as Submit does
		// (never cancel the run it started)
		if req.RequestID != "" {
			if _, ok, err := tx.Requests().Check(ctx, scope, "submit", req.RequestID); err != nil || ok {
				done = ok
				return err
			}
		}
		r, ok, err := tx.Runs().LatestByTask(ctx, scope, req.TaskID)
		if err == nil && ok && !store.TerminalRun(r.Status) {
			active, busy = r, true
		}
		return err
	}); err != nil {
		return RunRef{}, true, err
	}
	if done || !busy {
		return RunRef{}, false, nil // Submit answers from the request record / runs normally
	}
	switch req.Multitask {
	case MultitaskEnqueue:
		def := req.Definition
		ref, err := e.Enqueue(ctx, EnqueueInput{InputID: req.RequestID, TaskID: req.TaskID, Definition: &def, Content: req.Input})
		return ref, true, err
	case MultitaskSteer:
		err := e.Steer(ctx, SteerInput{InputID: req.RequestID, RunID: active.ID, Content: req.Input})
		return RunRef{TaskID: req.TaskID, RunID: active.ID}, true, err
	}
	// interrupt / rollback: cancel the active run, wait for it to finish
	// (it stops at its next boundary; in-flight tool work is aborted)
	if err := e.Cancel(ctx, active.ID); err != nil {
		return RunRef{}, true, err
	}
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := e.WaitTerminal(wctx, active.ID); err != nil {
		return RunRef{}, true, schema.Errorf(schema.CodeTaskBusy, "the active run did not stop in time: %v", err)
	}
	next := req
	next.Multitask = ""
	if req.Multitask == MultitaskRollback {
		next.continueFrom = active.PreviousRunID
		if next.continueFrom == "" {
			next.continueFrom = "-" // the cancelled run was the task's first
		}
	}
	ref, err := e.Submit(ctx, next)
	return ref, true, err
}
