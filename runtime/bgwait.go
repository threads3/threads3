package runtime

import (
	"context"
	"fmt"
	"strings"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Background sub-agents (task run_in_background) outlive the turn that
// started them, not the run: a parent ending its turn while some are still
// active parks in waiting/subagents instead of finishing (finishing would
// cancel them). When the last one ends, a notification listing the
// sub-agents that ended meanwhile is steered into the parent, which is
// re-queued and continues with them (Deep Agents' task notifications).

// activeChildrenTx counts a run's non-terminal children.
func activeChildrenTx(ctx context.Context, tx store.Tx, scope, runID string) (int, error) {
	cs, err := tx.Runs().ListChildren(ctx, scope, runID)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, c := range cs {
		if !store.TerminalRun(c.Status) {
			n++
		}
	}
	return n, nil
}

// wakeParentTx resumes the parent of a run that just reached a terminal
// state when the parent waits for its background sub-agents and none is
// active any more. Called inside the child's finalizing transaction.
func (e *Engine) wakeParentTx(ctx context.Context, tx store.Tx, child *store.RunRecord) error {
	if child.ParentRunID == "" {
		return nil
	}
	parent, err := tx.Runs().Get(ctx, child.Scope, child.ParentRunID)
	if err != nil {
		if schema.CodeOf(err) == schema.CodeNotFound {
			return nil
		}
		return err
	}
	if parent.WaitReason == store.WaitChild {
		return e.wakeIfChildMovedTx(ctx, tx, &parent)
	}
	return e.wakeIfDoneTx(ctx, tx, &parent)
}

// wakeIfDoneTx re-queues parent (waiting/subagents) with the notification
// once it has no active child.
func (e *Engine) wakeIfDoneTx(ctx context.Context, tx store.Tx, parent *store.RunRecord) error {
	if parent.Status != store.RunWaiting || parent.WaitReason != store.WaitSubagents {
		return nil
	}
	cs, err := tx.Runs().ListChildren(ctx, parent.Scope, parent.ID)
	if err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString(prompt(e.cfg.Prompts.SubagentsDone, subagentsDoneNote))
	for _, c := range cs {
		if !store.TerminalRun(c.Status) {
			return nil // still waiting
		}
		if c.FinishedAt == nil || c.FinishedAt.Before(parent.UpdatedAt) {
			continue // ended before the parent started waiting
		}
		res := c.Result
		if c.Error != nil {
			res = string(c.Error.Code) + ": " + c.Error.Message
		}
		if r := []rune(strings.TrimSpace(res)); len(r) > 1500 {
			res = string(r[:1500]) + "… (task_output with this run_id returns the full result)"
		}
		fmt.Fprintf(&b, "- run_id %s (%s): %s\n%s\n", c.ID, c.Definition.Name, c.Status, res)
	}
	content := TextInput(b.String())
	rec := &store.InputRecord{
		Scope: parent.Scope, ID: "bgdone:" + parent.ID + ":" + fmt.Sprint(parent.Version), TaskID: parent.TaskID,
		TargetRun: parent.ID, Mode: store.InputSteer, Status: store.InputAccepted,
		PayloadHash: hashJSON(content), Content: content, CreatedAt: e.now(),
	}
	if _, _, err := tx.Inputs().Insert(ctx, rec); err != nil {
		return err
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: parent.Scope, TaskID: parent.TaskID, RunID: parent.ID,
		Type: schema.EventInputAccepted,
		Data: eventData(inputData{InputID: rec.ID, Mode: store.InputSteer}),
	}); err != nil {
		return err
	}
	if err := e.setStatusTx(tx, parent, store.RunQueued, "", ""); err != nil {
		return err
	}
	parent.UpdatedAt = e.now()
	return tx.Runs().Update(ctx, parent, parent.Version)
}

// sweepSubagentWaits wakes parents whose last background sub-agent ended in
// a transaction that could not see the parent waiting yet (both committed
// concurrently). Runs every few scheduler ticks.
func (e *Engine) sweepSubagentWaits() {
	var waiting []store.RunRecord
	if err := e.readTx(e.ctx, func(tx store.Tx) error {
		rs, err := tx.Runs().ListByStatus(e.ctx, "", []string{store.RunWaiting})
		for _, r := range rs {
			if (r.WaitReason == store.WaitSubagents || r.WaitReason == store.WaitChild) && (r.OwnerEpoch == 0 || r.OwnerEpoch == e.epoch) {
				waiting = append(waiting, r)
			}
		}
		return err
	}); err != nil || len(waiting) == 0 {
		return
	}
	woke := false
	for _, r := range waiting {
		e.logTx("wake parent", r.ID, e.transact(e.ctx, func(tx store.Tx) error {
			cur, err := tx.Runs().Get(e.ctx, r.Scope, r.ID)
			if err != nil {
				return err
			}
			before := cur.Status
			wake := e.wakeIfDoneTx
			if cur.WaitReason == store.WaitChild {
				wake = e.wakeIfChildMovedTx
			}
			if err := wake(e.ctx, tx, &cur); err != nil {
				return err
			}
			woke = woke || cur.Status != before
			return nil
		}))
	}
	if woke {
		e.notify()
	}
}
