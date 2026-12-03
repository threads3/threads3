package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

// Execution machinery of the session loop: input turns, the Pregel
// step scheduler, task execution with kernel semantics, commits and
// projection delivery.

func messageEntries(ws []kernel.Write) (es []session.Entry, ids []string, others []kernel.Write, err error) {
	for _, w := range ws {
		if w.Channel != Messages.Name() {
			others = append(others, w)
			continue
		}
		var msgs []schema.Message
		if err := json.Unmarshal(w.Value, &msgs); err != nil {
			return nil, nil, nil, fmt.Errorf("agentkit: messages write: %w", err)
		}
		for _, m := range msgs {
			var e session.Entry
			if m.ID == RemoveAll {
				e, err = session.Compaction.New(session.CompactionData{})
			} else {
				e, err = session.Message.New(m)
			}
			if err != nil {
				return nil, nil, nil, err
			}
			e.ID = entryID()
			es, ids = append(es, e), append(ids, e.ID)
		}
	}
	return es, ids, others, nil
}

// writesOf is a finished task's full writes (its messages read back from
// their entries for an outcome recorded by an earlier invocation).
func (r *srun) writesOf(t string) ([]kernel.Write, error) {
	if ws, ok := r.full[t]; ok {
		return ws, nil
	}
	res := r.results[t]
	ws := fromWire(res.Writes)
	if len(res.Messages) == 0 {
		return ws, nil
	}
	var msgs []schema.Message
	for _, id := range res.Messages {
		e, ok := r.since[id]
		if !ok {
			return nil, fmt.Errorf("agentkit: session %s: task %s lost message entry %s", r.h.Header().ID, t, id)
		}
		if e.Type == session.Compaction.Name() {
			msgs = append(msgs, schema.Message{ID: RemoveAll})
			continue
		}
		m, err := session.Message.Decode(e)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return append([]kernel.Write{Messages.Set(msgs)}, ws...), nil
}

// newInput starts a new turn with writes; pending tasks are dropped and
// their recorded messages leave the conversation.
func (r *srun) newInput(ctx context.Context, writes []kernel.Write) error {
	var es []session.Entry
	if r.turn != "" {
		for _, t := range r.pending {
			for _, m := range r.results[t.ID].Messages {
				es = append(es, session.ContextEdit.MustNew(session.ContextEditData{Target: m, Omit: true}))
			}
		}
		es = append(es, session.TurnEnd.MustNew(session.TurnEndData{Start: r.turn, Reason: session.EndCancelled}))
	}
	turn := session.TurnStart.MustNew(session.TurnStartData{})
	turn.ID = entryID()
	msgs, _, others, err := messageEntries(writes)
	if err != nil {
		return err
	}
	state, err := r.state.Apply(r.a.channels, writes...)
	if err != nil {
		return err
	}
	step := 0
	if r.commitID != "" {
		step = r.step + 1
	}
	next := []taskSpec{{ID: fmt.Sprintf("%d:%s:0", step, r.a.topo.start), Node: r.a.topo.start}}
	c := recCommit.MustNew(commitRec{Step: step, Input: true, Writes: toWire(others), Next: next})
	c.ID = entryID()
	es = append(append(append(es, turn), msgs...), c)
	if err := r.record(ctx, false, es...); err != nil {
		return err
	}
	r.state, r.step, r.commitID, r.pending, r.turn = state, step, c.ID, next, turn.ID
	r.reset()
	return nil
}

// resume records the answers of in to the pending pauses.
func (r *srun) resume(ctx context.Context, in *kernel.Input) error {
	pending := r.pendingPauses()
	if len(pending) == 0 {
		return fmt.Errorf("thread %q: %w", r.thread, kernel.ErrNoInterrupt)
	}
	one, single := in.Resumed()
	each := in.ResumedEach()
	if single && len(pending) > 1 {
		return fmt.Errorf("kernel: %d interrupts pending; use ResumeEach", len(pending))
	}
	var es []session.Entry
	for _, p := range pending {
		val := one
		if !single {
			v, ok := each[p.ID]
			if !ok {
				continue
			}
			val = v
		}
		if p.Unknown {
			var rc kernel.Reconcile
			if err := json.Unmarshal(val, &rc); err != nil {
				return fmt.Errorf("kernel: %s needs a Reconcile verdict: %w", p.ID, err)
			}
			es = append(es, recReconcile.MustNew(reconcileRec{Task: p.TaskID, Reconcile: rc}))
			r.reconcile[p.TaskID] = &rc
			delete(r.open, p.TaskID)
			continue
		}
		rs := resumeRec{Task: p.TaskID, Key: p.key, Value: val}
		es = append(es, recResume.MustNew(rs))
		r.answer(rs)
	}
	if len(es) == 0 {
		return nil
	}
	return r.record(ctx, false, es...)
}

// runnable lists the pending tasks to run now: not finished, not
// waiting for an answer, not of unknown outcome.
func (r *srun) runnable() []taskSpec {
	waiting := map[string]bool{}
	for _, p := range r.pendingPauses() {
		waiting[p.TaskID] = true
	}
	var out []taskSpec
	for _, t := range r.pending {
		if _, done := r.results[t.ID]; !done && !waiting[t.ID] {
			out = append(out, t)
		}
	}
	return out
}

// loop runs steps until the thread ends, pauses or fails.
func (r *srun) loop(ctx context.Context) (*kernel.Result, error) {
	limit := r.a.cfg.limit
	for {
		if len(r.pending) == 0 {
			if r.turn != "" {
				if err := r.record(ctx, false, session.TurnEnd.MustNew(session.TurnEndData{Start: r.turn, Reason: session.EndDone})); err != nil {
					return nil, err
				}
				r.turn = ""
			}
			return r.result(nil), r.h.Flush(context.WithoutCancel(ctx))
		}
		if r.steps >= limit {
			return r.result(nil), errors.Join(kernel.ErrRecursionLimit, r.h.Flush(context.WithoutCancel(ctx)))
		}
		if err := r.runTasks(ctx, r.runnable()); err != nil {
			return nil, errors.Join(err, r.h.Flush(context.WithoutCancel(ctx)))
		}
		if ps := r.pendingPauses(); len(ps) > 0 {
			r.send(kernel.Event{Kind: kernel.EventInterrupt, Step: r.step, Interrupts: interrupts(ps)})
			return r.result(ps), r.h.Flush(context.WithoutCancel(ctx))
		}
		if err := r.commit(ctx); err != nil {
			return nil, err
		}
		r.steps++
	}
}

func (r *srun) result(ps []pause) *kernel.Result {
	return &kernel.Result{State: r.state, CheckpointID: r.commitID, Step: r.step, Interrupts: interrupts(ps)}
}

// runTasks runs ts in parallel (WithMaxParallelTools); the first failure
// cancels the others.
func (r *srun) runTasks(ctx context.Context, ts []taskSpec) error {
	if len(ts) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if len(ts) == 1 {
		return r.runTask(ctx, ts[0])
	}
	var sem chan struct{}
	if n := r.a.cfg.parallel; n > 0 {
		sem = make(chan struct{}, n)
	}
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for _, t := range ts {
		wg.Go(func() {
			if sem != nil {
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					return
				}
			}
			if err := r.runTask(ctx, t); err != nil {
				once.Do(func() { first = err; cancel(err) })
			}
		})
	}
	wg.Wait()
	if first == nil && context.Cause(ctx) != nil {
		return context.Cause(ctx)
	}
	return first
}

func (r *srun) runTask(ctx context.Context, t taskSpec) error {
	st := r.state
	if len(t.Writes) > 0 {
		st = st.With(fromWire(t.Writes)...)
	}
	r.mu.Lock()
	env := kernel.TaskEnv{
		Info: kernel.TaskInfo{ThreadID: r.thread, CheckpointID: r.commitID, TaskID: t.ID, Node: t.Node, Step: r.step, Attempt: 1,
			StepsLeft: r.a.cfg.limit - r.steps},
		Resumes: r.ordered[t.ID], Keyed: r.keyed[t.ID], Reconcile: r.reconcile[t.ID], Journal: r.journal[t.ID],
		Context: r.kcfg.Context, Store: r.a.cfg.store,
		Emit: r.send,
		Begin: func(info json.RawMessage) error {
			return r.record(ctx, true, recEffect.MustNew(effectRec{Task: t.ID, Info: info}))
		},
		Abandon: func() error { return r.record(ctx, false, recEffect.MustNew(effectRec{Task: t.ID, Abandoned: true})) },
		Record: func(key string, v json.RawMessage) error {
			r.mu.Lock()
			r.journaled(t.ID, key, v)
			r.mu.Unlock()
			return r.record(ctx, false, recJournal.MustNew(journalRec{Task: t.ID, Key: key, Value: v}))
		},
	}
	delete(r.reconcile, t.ID) // a verdict applies to one attempt
	r.mu.Unlock()
	fn := r.a.topo.nodes[t.Node]
	if fn == nil {
		return fmt.Errorf("agentkit: session %s schedules unknown node %q", r.h.Header().ID, t.Node)
	}
	var captured []Commit
	ctx = context.WithValue(ctx, commitCaptureKey{}, &captured)
	out, err := kernel.RunTask(ctx, env, fn, st)
	if err != nil {
		return err
	}
	if ir := out.Interrupt; ir != nil {
		p := pauseRec{Task: t.ID, Node: t.Node, Index: ir.Index, Key: ir.Key, Value: ir.Value}
		r.mu.Lock()
		r.pauses[t.ID] = append(r.pauses[t.ID], p)
		r.mu.Unlock()
		return r.record(ctx, false, recPause.MustNew(p))
	}
	var ws []kernel.Write
	res := resultRec{Task: t.ID, Node: t.Node}
	if c := out.Command; c != nil {
		ws, res.Goto = c.Update, c.Goto
		for _, s := range c.Send {
			res.Sends = append(res.Sends, taskSpec{Node: s.Node, Writes: toWire(s.Update)})
		}
	}
	msgs, ids, others, err := messageEntries(ws)
	if err != nil {
		return err
	}
	res.Writes, res.Messages = toWire(others), ids
	for _, cm := range captured {
		res.Denied = res.Denied || cm.Denied
		res.Replaced = res.Replaced || cm.Replaced
	}
	// The step's last finishing task stages its entries instead of
	// appending: the commit follows within the same loop iteration and
	// takes them along in one transaction — one fsync per step instead
	// of two. Anything in between (a pause from a sibling cannot exist
	// here: paused tasks carry no result, so this one would not be the
	// last) would flush the stage anyway. The memory state updates in
	// the same critical section as the last-task check, so exactly one
	// task can ever stage a step's tail.
	r.mu.Lock()
	r.results[t.ID], r.full[t.ID] = res, ws
	if len(captured) > 0 {
		r.commits[t.ID] = captured
	}
	delete(r.open, t.ID)
	last := len(r.results) == len(r.pending)
	if last {
		r.staged = append(msgs, recResult.MustNew(res))
	}
	r.mu.Unlock()
	if !last {
		if err := r.record(ctx, false, append(msgs, recResult.MustNew(res))...); err != nil {
			return err
		}
	}
	for _, fn := range out.AfterCommit {
		fn()
	}
	r.send(kernel.Event{Kind: kernel.EventUpdates, Step: r.step, Node: t.Node, TaskID: t.ID, Writes: ws})
	return nil
}

// commit applies the finished step's writes (in task order) and records
// the next step.
func (r *srun) commit(ctx context.Context) error {
	var ws []kernel.Write
	ran := make([]string, 0, len(r.pending))
	for _, t := range r.pending {
		tw, err := r.writesOf(t.ID)
		if err != nil {
			return err
		}
		ws = append(ws, tw...)
		ran = append(ran, t.ID)
	}
	state, err := r.state.Apply(r.a.channels, ws...)
	if err != nil {
		return err
	}
	next := r.schedule(r.step+1, state)
	c := recCommit.MustNew(commitRec{Step: r.step + 1, Tasks: ran, Next: next})
	c.ID = entryID()
	batch := []session.Entry{c}
	r.noSnap++
	if r.noSnap >= snapEvery {
		batch = append(batch, recSnap.MustNew(snapRec{Turn: r.turn, State: snapWrites(state, r.a.channels)}))
		r.noSnap = 0
	}
	if err := r.record(ctx, false, batch...); err != nil {
		return err
	}
	if fn := r.a.cfg.commitObserver; fn != nil {
		r.deliverCommits(ctx, fn, ran, c.ID)
	}
	r.state, r.step, r.commitID, r.pending = state, r.step+1, c.ID, next
	r.reset()
	return nil
}

// deliverCommits hands the step's commits to the observer in task order,
// after their commit record is durable. Tasks that finished in this
// invocation deliver their captured commits; a task finished in an
// earlier one (the step paused in between) is reconstructed from the
// log. A failing observer is noted and the run continues: the log
// already holds the step.
func (r *srun) deliverCommits(ctx context.Context, fn func(context.Context, Commit) error, ran []string, entryID string) {
	r.mu.Lock()
	ordered := make([]Commit, 0, len(ran))
	for _, t := range ran {
		if cms := r.commits[t]; len(cms) > 0 {
			ordered = append(ordered, cms...)
			continue
		}
		if cm, err := r.reconstructCommit(t); err == nil {
			ordered = append(ordered, cm)
		}
	}
	r.mu.Unlock()
	r.deliver(ctx, fn, withEntry(ordered, entryID))
}

func (r *srun) deliver(ctx context.Context, fn func(context.Context, Commit) error, ordered []Commit) {
	for _, cm := range ordered {
		cm.Thread = r.thread
		if err := fn(ctx, cm); err != nil {
			EmitNote(ctx, Note{Middleware: "agentkit", Hook: "commit_observer", Note: err.Error()})
		}
	}
}

// withEntry stamps the commit record's entry id on every commit of the
// step (one entry per step; the task index inside distinguishes them).
func withEntry(cms []Commit, entryID string) []Commit {
	for i := range cms {
		cms[i].EntryID = entryID
	}
	return cms
}

// reconstructCommit rebuilds the commit of a task whose capture is gone
// (it finished in an earlier invocation) from the log: messages decode
// from the task's entries, the writes from its outcome record, the tool
// call is scanned back out of the conversation state, and denied/replaced
// come from the outcome record's metadata. A reset history (Replaced) is
// the one lossy corner: the rewritten list is not in the entries, so
// Messages holds only what the step appended.
func (r *srun) reconstructCommit(t string) (Commit, error) {
	return r.reconstructIn(t, func(tcID string) (json.RawMessage, bool) {
		var in json.RawMessage
		for _, m := range Messages.Shared(r.state) {
			for _, ub := range m.Content {
				if ub.Type == schema.BlockToolUse && ub.ToolCallID == tcID {
					in = ub.Input
				}
			}
		}
		return in, in != nil
	})
}

// reconstructIn is reconstructCommit with an explicit call finder:
// replay scans the log backwards (the conversation state is not built
// yet), a live commit scans the pre-commit state.
func (r *srun) reconstructIn(t string, findCall func(tcID string) (json.RawMessage, bool)) (Commit, error) {
	res, ok := r.results[t]
	if !ok {
		return Commit{}, fmt.Errorf("agentkit: session %s: task %s has no outcome", r.h.Header().ID, t)
	}
	ws, err := r.writesOf(t)
	if err != nil {
		return Commit{}, err
	}
	node := res.Node
	if node != "model" && node != "tools" {
		node = "hooks"
	}
	cm := Commit{Node: node, Writes: ws, Replaced: res.Replaced, Denied: res.Denied,
		Steered: written[string](ws, steerApplied.Name())}
	for _, mid := range res.Messages {
		e, ok := r.since[mid]
		if !ok {
			return Commit{}, fmt.Errorf("agentkit: session %s: task %s lost message entry %s", r.h.Header().ID, t, mid)
		}
		if e.Type == session.Compaction.Name() {
			continue // the reset marker; the rewritten history is not re-derivable
		}
		m, err := session.Message.Decode(e)
		if err != nil {
			return Commit{}, err
		}
		cm.Messages = append(cm.Messages, m)
	}
	if node != "tools" || len(cm.Messages) == 0 {
		return cm, nil
	}
	for _, b := range cm.Messages[0].Content {
		if b.Type != schema.BlockToolResult {
			continue
		}
		cm.Result = &tool.Result{Content: b.Content, IsError: b.IsError}
		cm.Call = &ToolUse{ID: b.ToolCallID, Name: b.ToolName}
		if in, ok := findCall(b.ToolCallID); ok {
			cm.Call.Input = in
		}
	}
	return cm, nil
}

// snapEvery is how often (in commits) a recovery snapshot is written.
// A var so tests can force the adoption path on short threads.
func (r *srun) schedule(step int, state kernel.State) []taskSpec {
	var out []taskSpec
	seen := map[string]bool{}
	add := func(node string, ws []wireWrite, send bool) {
		if node == "" || node == kernel.END {
			return
		}
		if !send {
			if seen[node] {
				return
			}
			seen[node] = true
		}
		out = append(out, taskSpec{ID: fmt.Sprintf("%d:%s:%d", step, node, len(out)), Node: node, Writes: ws})
	}
	topo := r.a.topo
	for _, t := range r.pending {
		res := r.results[t.ID]
		switch {
		case len(res.Goto) > 0 || len(res.Sends) > 0:
			for _, g := range res.Goto {
				add(g, nil, false)
			}
			for _, s := range res.Sends {
				add(s.Node, s.Writes, true)
			}
		case t.Node == topo.sendFrom:
			for _, s := range topo.route(state) {
				add(s.Node, toWire(s.Update), true)
			}
		default:
			for _, to := range topo.edges[t.Node] {
				add(to, nil, false)
			}
		}
	}
	return out
}

// sessionRun is one invocation on the thread's session.
