package runtime

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// watchBuffer bounds a subscriber's backlog; exceeding it disconnects the
// subscriber rather than stalling the engine.
const watchBuffer = 1024

// subscription is one Watch consumer. A pump goroutine serializes a
// replay prefix followed by live events into ch.
type subscription struct {
	ch     chan schema.Event
	mu     sync.Mutex
	queue  []schema.Event
	notify chan struct{}
	// replayTail is the highest persisted seq delivered by the history
	// replay; live persisted events with seq <= replayTail are skipped.
	replayTail int64
	done       bool // queue closed; pump drains, closes ch, exits
}

// enqueue appends a live event; exceeding watchBuffer drops the sub.
// Callers hold Engine.subsMu.
func (s *subscription) enqueue(ev schema.Event) {
	s.mu.Lock()
	if !ev.Provisional && ev.Seq > 0 && ev.Seq <= s.replayTail {
		s.mu.Unlock()
		return // already delivered by replay
	}
	if len(s.queue) >= watchBuffer {
		s.done = true
	} else {
		s.queue = append(s.queue, ev)
		if ev.Type == schema.EventRunFinished {
			s.done = true
		}
	}
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// close marks the subscription finished after draining.
func (s *subscription) close() {
	s.mu.Lock()
	s.done = true
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// pump drains queue into ch until done and empty.
func (s *subscription) pump() {
	defer close(s.ch)
	for {
		s.mu.Lock()
		if len(s.queue) == 0 {
			if s.done {
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
			<-s.notify
			continue
		}
		ev := s.queue[0]
		s.queue = s.queue[1:]
		s.mu.Unlock()
		s.ch <- ev
	}
}

// Watch subscribes to a run's event stream: persisted events after
// afterSeq are replayed first (post-commit only), then live events.
// Provisional message.delta events arrive with Seq 0 and are never
// persisted. The channel closes after run.finished, when the subscriber
// falls more than 1024 events behind, on ctx cancel, or on engine Close.
func (e *Engine) Watch(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error) {
	scope := ScopeOf(ctx)
	// T28: verify the run exists in the caller's scope before
	// subscribing — otherwise another scope's live events would leak.
	if err := e.readTx(ctx, func(tx store.Tx) error {
		_, err := tx.Runs().Get(ctx, scope, runID)
		return err
	}); err != nil {
		return nil, err
	}
	s := &subscription{ch: make(chan schema.Event, watchBuffer), notify: make(chan struct{}, 1)}

	// Serialize subscribe+replay under subsMu: publishers cannot insert a
	// live event ahead of the replay, and events already committed are
	// deduplicated by seq through replayTail.
	e.subsMu.Lock()
	e.subs[runID] = append(e.subs[runID], s)
	if e.subScope == nil {
		e.subScope = map[string]string{}
	}
	e.subScope[runID] = scope
	evs, err := e.store.ReadEvents(ctx, store.EventQuery{Scope: scope, RunID: runID, AfterSeq: afterSeq})
	if err != nil {
		e.removeSubLocked(runID, s)
		e.subsMu.Unlock()
		return nil, err
	}
	s.mu.Lock()
	for _, ev := range evs {
		s.queue = append(s.queue, ev)
		if ev.Seq > s.replayTail {
			s.replayTail = ev.Seq
		}
		if ev.Type == schema.EventRunFinished {
			s.done = true
		}
	}
	s.mu.Unlock()
	// Keep the publish high-water at or above the replay tail.
	if s.replayTail > e.pubSeq[runID] {
		e.pubSeq[runID] = s.replayTail
	}
	e.subsMu.Unlock()

	go s.pump()
	go func() {
		<-ctx.Done()
		e.subsMu.Lock()
		e.removeSubLocked(runID, s)
		e.subsMu.Unlock()
		s.close()
	}()
	return s.ch, nil
}

func (e *Engine) removeSubLocked(runID string, s *subscription) {
	subs := e.subs[runID]
	for i, x := range subs {
		if x == s {
			e.subs[runID] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
	if len(e.subs[runID]) == 0 {
		delete(e.subs, runID)
		delete(e.subScope, runID)
	}
}

// Get returns a snapshot of the run: record, messages, calls and pending
// approvals.
func (e *Engine) Get(ctx context.Context, runID string) (RunView, error) {
	scope := ScopeOf(ctx)
	var v RunView
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		v.Record, err = tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		v.Messages, err = e.msgs(tx).List(ctx, scope, runID)
		if err != nil {
			return err
		}
		v.Calls, err = tx.Calls().ListByRun(ctx, scope, runID)
		if err != nil {
			return err
		}
		if v.Pending, err = e.pendingOfRun(ctx, tx, scope, runID, v.Calls); err != nil {
			return err
		}
		children, err := tx.Runs().ListChildren(ctx, scope, runID)
		if err != nil {
			return err
		}
		for _, ch := range children {
			v.Children = append(v.Children, ChildRef{
				RunID: ch.ID, CallID: ch.ParentCallID,
				Status: ch.Status, TaskID: ch.TaskID,
				AgentName: ch.Definition.Name,
			})
			// a graph parked on its agent node's sub-agent: that child's
			// approvals (questions) are answered from the graph run's view
			if v.Record.Status == store.RunWaiting && v.Record.WaitReason == store.WaitChild && waitsForPerson(ch) {
				calls, err := tx.Calls().ListByRun(ctx, scope, ch.ID)
				if err != nil {
					return err
				}
				cp, err := e.pendingOfRun(ctx, tx, scope, ch.ID, calls)
				if err != nil {
					return err
				}
				v.Pending = append(v.Pending, cp...)
			}
		}
		for _, c := range v.Calls {
			recs, err := tx.Reconciliations().List(ctx, scope, c.CallID)
			if err != nil {
				return err
			}
			if len(recs) > 0 {
				if v.Reconciliations == nil {
					v.Reconciliations = map[string][]store.ReconciliationRecord{}
				}
				v.Reconciliations[c.CallID] = recs
			}
		}
		if v.Record.Definition.Graph != "" {
			gv := &GraphView{}
			if cp, err := tx.Graph().GetCheckpoint(ctx, scope, runID); err == nil {
				gv.Version = cp.Checkpoint
				gv.State = cp.State
				gv.Frontier = cp.Frontier
			}
			gv.Steps, _ = tx.Graph().ListSteps(ctx, scope, runID)
			v.Graph = gv
		}
		return nil
	})
	return v, err
}

// pendingOfRun lists runID's pending approvals with their calls' names,
// inputs and policy reasons.
func (e *Engine) pendingOfRun(ctx context.Context, tx store.Tx, scope, runID string, calls []store.CallRecord) ([]PendingApproval, error) {
	pending, err := tx.Approvals().PendingForRun(ctx, scope, runID)
	if err != nil || len(pending) == 0 {
		return nil, err
	}
	byCall := map[string]store.CallRecord{}
	for _, c := range calls {
		byCall[c.CallID] = c
	}
	var out []PendingApproval
	for _, ap := range pending {
		pa := PendingApproval{
			CallID: ap.CallID, RunID: ap.RunID,
			ArgsHash: ap.ArgsHash, Version: ap.Version,
			ExpiresAt: ap.ExpiresAt,
		}
		if c, ok := byCall[ap.CallID]; ok {
			pa.Name = c.Name
			pa.Input = c.Input
			if t, ok2 := e.tools.Get(c.Name); ok2 {
				if sp := t.Spec(); sp.Classify != nil {
					pa.Reason = prebuilt.ClassReason(sp.Classify(c.Input))
				}
			}
		}
		out = append(out, pa)
	}
	e.attachRewrites(ctx, scope, runID, out)
	return out, nil
}

// ListRuns returns the scope's newest runs, most recent first.
func (e *Engine) ListRuns(ctx context.Context, limit int) ([]store.RunRecord, error) {
	scope := ScopeOf(ctx)
	var runs []store.RunRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		runs, err = tx.Runs().ListRecent(ctx, scope, limit)
		return err
	})
	return runs, err
}

// Wait blocks until the run reaches a terminal status or enters waiting
// (so callers can act on approvals/reconcile). ctx expiry only aborts the
// wait — the run itself is unaffected (T44).
func (e *Engine) Wait(ctx context.Context, runID string) (RunView, error) {
	return e.wait(ctx, runID, false)
}

// WaitTerminal blocks until the run reaches a terminal status.
func (e *Engine) WaitTerminal(ctx context.Context, runID string) (RunView, error) {
	return e.wait(ctx, runID, true)
}

func (e *Engine) wait(ctx context.Context, runID string, terminalOnly bool) (RunView, error) {
	v, err := e.Get(ctx, runID)
	if err != nil {
		return v, err
	}
	if store.TerminalRun(v.Record.Status) || (!terminalOnly && v.Record.Status == store.RunWaiting) {
		return v, nil
	}
	ch, err := e.Watch(ctx, runID, 0)
	if err != nil {
		return v, err
	}
	for {
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case ev, ok := <-ch:
			if !ok {
				return e.Get(ctx, runID)
			}
			if ev.Type == schema.EventRunFinished {
				return e.Get(ctx, runID)
			}
			if ev.Type == schema.EventRunStateChanged {
				var d stateChangedData
				if json.Unmarshal(ev.Data, &d) == nil {
					if store.TerminalRun(d.To) || (!terminalOnly && d.To == store.RunWaiting) {
						return e.Get(ctx, runID)
					}
				}
			}
		}
	}
}

// LatestRunOfTask returns the newest run of a task in the caller's scope;
// ok is false when the task has no runs (or does not exist).
func (e *Engine) LatestRunOfTask(ctx context.Context, taskID string) (run store.RunRecord, ok bool, err error) {
	scope := ScopeOf(ctx)
	err = e.readTx(ctx, func(tx store.Tx) error {
		run, ok, err = tx.Runs().LatestByTask(ctx, scope, taskID)
		return err
	})
	return run, ok, err
}

// attachRewrites joins the prepare_tool_call rewrites recorded for the
// pending calls (middleware.applied events with original_input).
func (e *Engine) attachRewrites(ctx context.Context, scope, runID string, pending []PendingApproval) {
	idx := map[string]int{}
	for i, p := range pending {
		idx[p.CallID] = i
	}
	var after int64
	for {
		evs, err := e.store.ReadEvents(ctx, store.EventQuery{Scope: scope, RunID: runID, AfterSeq: after, Limit: 500})
		if err != nil {
			return
		}
		for _, ev := range evs {
			after = ev.Seq
			if ev.Type != schema.EventMiddlewareApplied {
				continue
			}
			var n MiddlewareNote
			if json.Unmarshal(ev.Data, &n) != nil || len(n.OriginalInput) == 0 {
				continue
			}
			if i, ok := idx[n.CallID]; ok {
				pending[i].Rewrites = append(pending[i].Rewrites, InputRewrite{Middleware: n.Middleware, OriginalInput: n.OriginalInput})
			}
		}
		if len(evs) < 500 {
			return
		}
	}
}
