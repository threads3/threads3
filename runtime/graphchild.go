package runtime

import (
	"context"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// A graph agent node's sub-agent that waits for a person (a tool approval,
// an ask_user question, a reconciliation) parks the graph run in
// waiting/child instead of holding its worker: the run's view lists the
// child's pending approvals, so the same approval / question card answers
// it. When the child moves on (decided, re-queued, finished), the graph is
// re-queued and the node re-attaches to the same child run.

// waitsForPerson reports whether r is parked on a human action (not on its
// own background sub-agents).
func waitsForPerson(r store.RunRecord) bool {
	return r.Status == store.RunWaiting && r.WaitReason != store.WaitSubagents
}

// awaitGraphChild waits for the node's child run to end; park is
// store.WaitChild when the graph run parked (or was parked meanwhile)
// because the child waits for a person.
func (e *Engine) awaitGraphChild(ctx context.Context, scope, runID string, step *store.GraphStepRecord) (RunView, string, error) {
	for {
		v, err := e.Wait(ctx, step.ChildRunID)
		if err != nil || store.TerminalRun(v.Record.Status) {
			return v, "", err
		}
		if !waitsForPerson(v.Record) {
			v, err = e.WaitTerminal(ctx, step.ChildRunID)
			return v, "", err
		}
		moved := false
		err = e.transactRetry(context.Background(), func() { moved = false }, func(tx store.Tx) error {
			bg := context.Background()
			child, err := tx.Runs().Get(bg, scope, step.ChildRunID)
			if err != nil {
				return err
			}
			if !waitsForPerson(child) {
				moved = true
				return nil
			}
			run, err := tx.Runs().Get(bg, scope, runID)
			if err != nil {
				return err
			}
			if run.Status != store.RunRunning || run.CancelRequested {
				return nil // parked by a sibling branch or being cancelled: resume decides
			}
			if err := e.setStatusTx(tx, &run, store.RunWaiting, store.WaitChild,
				"graph node "+step.Node+": sub-agent waits for the user"); err != nil {
				return err
			}
			run.UpdatedAt = e.now()
			return tx.Runs().Update(bg, &run, run.Version)
		})
		if err != nil {
			return v, "", err
		}
		if !moved {
			return v, store.WaitChild, nil
		}
	}
}

// wakeGraphParentTx re-queues the graph run waiting/child on childID once
// that child no longer waits for a person; it returns the woken run's id.
func (e *Engine) wakeGraphParentTx(ctx context.Context, tx store.Tx, scope, childID string) (string, error) {
	child, err := tx.Runs().Get(ctx, scope, childID)
	if err != nil || child.ParentRunID == "" || waitsForPerson(child) {
		return "", err
	}
	parent, err := tx.Runs().Get(ctx, scope, child.ParentRunID)
	if err != nil {
		if schema.CodeOf(err) == schema.CodeNotFound {
			return "", nil
		}
		return "", err
	}
	if parent.Status != store.RunWaiting || parent.WaitReason != store.WaitChild {
		return "", nil
	}
	if err := e.setStatusTx(tx, &parent, store.RunQueued, "", "sub-agent resumed"); err != nil {
		return "", err
	}
	parent.UpdatedAt = e.now()
	return parent.ID, tx.Runs().Update(ctx, &parent, parent.Version)
}

// wakeIfChildMovedTx re-queues parent (waiting/child) when none of its
// children waits for a person any more (the sweep's safety net for
// transitions that do not wake it themselves, e.g. ProvideInput).
func (e *Engine) wakeIfChildMovedTx(ctx context.Context, tx store.Tx, parent *store.RunRecord) error {
	if parent.Status != store.RunWaiting || parent.WaitReason != store.WaitChild {
		return nil
	}
	cs, err := tx.Runs().ListChildren(ctx, parent.Scope, parent.ID)
	if err != nil {
		return err
	}
	for _, c := range cs {
		if waitsForPerson(c) {
			return nil
		}
	}
	if err := e.setStatusTx(tx, parent, store.RunQueued, "", "sub-agent resumed"); err != nil {
		return err
	}
	parent.UpdatedAt = e.now()
	return tx.Runs().Update(ctx, parent, parent.Version)
}
