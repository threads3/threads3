package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

// WithSessionStore runs the agent's threads on a session log — the only
// thread runtime: one session per thread (SessionID) holds the
// conversation as Message entries — the single copy, so session.Load
// shows the thread as the model sees it — and the scheduler's steps and
// task outcomes as agentkit.* entries. The agent's graph, middleware and
// tools are unchanged: every hook, the model call and each tool call run
// as tasks with kernel semantics (kernel.RunTask: Interrupt and
// InterruptFor pauses, Journal, BeginEffect and Reconcile, Emit), a
// finished task is never run again, and a thread resumes from the log
// alone after a crash.
//
// The session's write handle is the thread's lock: a second writer —
// another process on a NewJSONL store too — waits (MultitaskEnqueue) or
// fails with kernel.ErrThreadBusy (MultitaskReject). Durability: sync
// (default) flushes every outcome; async and exit flush when the
// invocation ends; an effect mark (BeginEffect) is always flushed first.
//
// Without the option the agent uses an in-memory session store. Build
// projections from the log with WithCommitObserver or a session
// projection — there is no host transaction to commit into. Graph()
// describes the topology only: history and time travel are the
// session's.
func WithSessionStore(st session.Store) Option {
	return func(c *config) error {
		if st == nil {
			return errors.New("agentkit: WithSessionStore(nil)")
		}
		c.sessions = st
		return nil
	}
}

// SessionID is the session a thread is stored in (WithSessionStore,
// WithSessionLog): the thread id when it is a valid session id, else
// "t-" and a hash of it.
func SessionID(thread string) string { return (&SessionLog{}).SessionID(thread) }

// topology is the agent's graph as the session loop schedules it.
type topology struct {
	nodes    map[string]kernel.Node
	edges    map[string][]string
	start    string
	sendFrom string
	route    func(kernel.State) []kernel.Send
}

func newTopology() *topology {
	return &topology{nodes: map[string]kernel.Node{}, edges: map[string][]string{}}
}

// threadLocks serializes a thread's invocations within the process.
type threadLocks struct {
	mu sync.Mutex
	m  map[string]chan struct{}
}

func (l *threadLocks) lock(ctx context.Context, thread string, reject bool) (func(), error) {
	l.mu.Lock()
	if l.m == nil {
		l.m = map[string]chan struct{}{}
	}
	ch, ok := l.m[thread]
	if !ok {
		ch = make(chan struct{}, 1)
		l.m[thread] = ch
	}
	l.mu.Unlock()
	if reject {
		select {
		case ch <- struct{}{}:
		default:
			return nil, kernel.ErrThreadBusy
		}
	} else {
		select {
		case ch <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return func() { <-ch }, nil
}

func (a *Agent) openSession(ctx context.Context, thread string, reject bool) (session.Handle, error) {
	id := SessionID(thread)
	wait := 20 * time.Millisecond
	for {
		h, err := a.cfg.sessions.Open(ctx, id, session.ReadWrite)
		if errors.Is(err, session.ErrNotFound) {
			h, err = a.cfg.sessions.Create(ctx, session.Header{ID: id, Meta: map[string]string{"thread": thread, "agent": a.cfg.name}})
			if errors.Is(err, session.ErrExists) {
				continue // created meanwhile
			}
		}
		if !errors.Is(err, session.ErrAlreadyOwned) {
			return h, err
		}
		if reject {
			return nil, kernel.ErrThreadBusy
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, time.Second)
	}
}

// srun is one invocation (or one read) of a thread on its session.
type srun struct {
	a      *Agent
	h      session.Handle
	thread string
	kcfg   kernel.Config
	sync   bool
	steps  int // steps run by this invocation

	emitMu sync.Mutex
	emit   func(kernel.Event) error
	cancel context.CancelCauseFunc

	state    kernel.State // committed
	step     int
	commitID string
	turn     string
	pending  []taskSpec
	noSnap   int // commits since the last snapshot

	mu        sync.Mutex // the task maps, while tasks run in parallel
	results   map[string]resultRec
	full      map[string][]kernel.Write // results' writes, message writes included
	pauses    map[string][]pauseRec
	ordered   map[string][]json.RawMessage
	keyed     map[string]map[string]json.RawMessage
	reconcile map[string]*kernel.Reconcile
	journal   map[string]map[string]json.RawMessage
	open      map[string]json.RawMessage // begun effects without an outcome
	since     map[string]session.Entry   // message entries since the last commit
	commits   map[string][]Commit        // commits the step's tasks captured (commit observer)

	// staged holds the finished-on-last task's result entries when the
	// step is one record short of committing: they go out with the
	// commit record in one append (one fsync per step instead of two).
	// Every record() prepends them, so pauses, effect marks and loop
	// exits never strand them; recovery semantics are unchanged —
	// the entries hit the log in the same order, just batched later.
	staged []session.Entry
}

func (a *Agent) newRun(h session.Handle, cfg kernel.Config) *srun {
	d := cfg.Durability
	if d == "" {
		d = a.cfg.durable
	}
	r := &srun{a: a, h: h, thread: cfg.ThreadID, kcfg: cfg, sync: d == "" || d == kernel.DurabilitySync}
	r.reset()
	return r
}

func (r *srun) reset() {
	r.results, r.full, r.pauses = map[string]resultRec{}, map[string][]kernel.Write{}, map[string][]pauseRec{}
	r.ordered, r.keyed, r.reconcile = map[string][]json.RawMessage{}, map[string]map[string]json.RawMessage{}, map[string]*kernel.Reconcile{}
	r.journal, r.open, r.since = map[string]map[string]json.RawMessage{}, map[string]json.RawMessage{}, map[string]session.Entry{}
	r.commits = map[string][]Commit{}
}

// load rebuilds the committed state and the pending step from the log;
// a writer then hides message entries no task outcome claims (a torn
// append).
func (r *srun) load(ctx context.Context) error {
	es, err := session.All(ctx, r.h)
	if err != nil {
		return err
	}
	path, err := session.Path(es, r.h.Leaf())
	if err != nil {
		return err
	}
	state, commitAt, hostAt := kernel.State{}, -1, -1
	claimed := map[string]bool{}
	var replayed []Commit
	start := 0
	// a snapshot and its commit are one batch: adopting them skips
	// folding every older commit (they only build channel state, which
	// the snapshot carries). Anything before them stays undecoded.
	if si := lastSnap(path); si > 0 && path[si-1].Type == recCommit.Name() {
		snap, err := recSnap.Decode(path[si])
		if err != nil {
			return err
		}
		c, err := recCommit.Decode(path[si-1])
		if err != nil {
			return err
		}
		state = kernel.State{}.With(fromWire(snap.State)...)
		r.step, r.commitID, r.pending, r.turn = c.Step, path[si-1].ID, c.Next, snap.Turn
		commitAt, start = si-1, si+1
	}
	for i := start; i < len(path); i++ {
		e := path[i]
		switch e.Type {
		case session.TurnStart.Name():
			r.turn = e.ID
		case session.TurnEnd.Name():
			r.turn = ""
		case session.Message.Name(), session.Compaction.Name():
			r.since[e.ID] = e
		case recCommit.Name():
			c, err := recCommit.Decode(e)
			if err != nil {
				return err
			}
			if r.a.cfg.commitObserver != nil {
				findCall := func(tcID string) (json.RawMessage, bool) {
					for j := i - 1; j >= 0; j-- {
						if path[j].Type != session.Message.Name() {
							continue
						}
						m, err := session.Message.Decode(path[j])
						if err != nil {
							continue
						}
						for _, ub := range m.Content {
							if ub.Type == schema.BlockToolUse && ub.ToolCallID == tcID {
								return ub.Input, true
							}
						}
					}
					return nil, false
				}
				for _, t := range c.Tasks {
					if cm, rerr := r.reconstructIn(t, findCall); rerr == nil {
						cm.Replay = true
						cm.EntryID = e.ID
						replayed = append(replayed, cm)
					}
				}
			}
			var ws []kernel.Write
			if c.Input {
				ws = fromWire(c.Writes)
			}
			for _, t := range c.Tasks {
				ws = append(ws, fromWire(r.results[t].Writes)...)
			}
			if state, err = state.Apply(r.a.channels, ws...); err != nil {
				return err
			}
			r.step, r.commitID, r.pending, commitAt = c.Step, e.ID, c.Next, i
			r.reset()
		case recResult.Name():
			res, err := recResult.Decode(e)
			if err != nil {
				return err
			}
			r.results[res.Task] = res
			delete(r.open, res.Task)
			for _, m := range res.Messages {
				claimed[m] = true
			}
		case recHost.Name():
			hr, err := recHost.Decode(e)
			if err != nil {
				return err
			}
			for _, id := range hr.Entries {
				claimed[id] = true
			}
			hostAt = i
		case recPause.Name():
			p, err := recPause.Decode(e)
			if err != nil {
				return err
			}
			r.pauses[p.Task] = append(r.pauses[p.Task], p)
		case recResume.Name():
			rs, err := recResume.Decode(e)
			if err != nil {
				return err
			}
			r.answer(rs)
		case recJournal.Name():
			j, err := recJournal.Decode(e)
			if err != nil {
				return err
			}
			r.journaled(j.Task, j.Key, j.Value)
		case recEffect.Name():
			ef, err := recEffect.Decode(e)
			if err != nil {
				return err
			}
			if ef.Abandoned {
				delete(r.open, ef.Task)
			} else {
				r.open[ef.Task] = ef.Info
			}
		case recReconcile.Name():
			rc, err := recReconcile.Decode(e)
			if err != nil {
				return err
			}
			r.reconcile[rc.Task] = &rc.Reconcile
			delete(r.open, rc.Task)
		}
	}
	// The committed conversation reaches the last commit — or a host
	// batch after it: a recHost exists only when its whole batch landed,
	// so extending the boundary there cannot admit a torn entry (a tear
	// always follows the batch, outside the boundary). Scheduler state
	// still rebuilds from commits alone.
	viewEnd := commitAt
	if hostAt > viewEnd {
		viewEnd = hostAt
	}
	if viewEnd >= 0 {
		v, err := session.BuildView(path[:viewEnd+1])
		if err != nil {
			return err
		}
		state = state.With(Messages.Set(v.Messages))
	}
	r.state = state
	if fn := r.a.cfg.commitObserver; fn != nil && len(replayed) > 0 {
		r.deliver(ctx, fn, replayed)
	}
	var orphans []session.Entry
	for id := range r.since {
		if !claimed[id] {
			orphans = append(orphans, session.ContextEdit.MustNew(session.ContextEditData{Target: id, Omit: true}))
		}
	}
	if len(orphans) > 0 && r.h.Access() == session.ReadWrite {
		return r.record(ctx, true, orphans...)
	}
	return nil
}

func (r *srun) answer(rs resumeRec) {
	if rs.Key != "" {
		if r.keyed[rs.Task] == nil {
			r.keyed[rs.Task] = map[string]json.RawMessage{}
		}
		r.keyed[rs.Task][rs.Key] = rs.Value
		return
	}
	r.ordered[rs.Task] = append(r.ordered[rs.Task], rs.Value)
}

func (r *srun) journaled(task, key string, v json.RawMessage) {
	if r.journal[task] == nil {
		r.journal[task] = map[string]json.RawMessage{}
	}
	r.journal[task][key] = v
}

// record appends es (and flushes in sync mode, or when always). Any
// staged entries go first: a step's last result rides along with the
// next append — most often its own commit — so the pair costs one
// transaction and one fsync instead of two. Batching never reorders
// the log: staging only happens once every task of the step finished,
// after which no task-internal record (journal, effect, pause) can
// precede it.
func (r *srun) record(ctx context.Context, always bool, es ...session.Entry) error {
	ctx = context.WithoutCancel(ctx)
	r.mu.Lock()
	if len(r.staged) > 0 {
		es = append(r.staged, es...)
		r.staged = nil
	}
	r.mu.Unlock()
	if len(es) == 0 {
		if r.sync || always {
			return r.h.Flush(ctx)
		}
		return nil
	}
	if _, err := r.h.Append(ctx, es...); err != nil {
		return err
	}
	if r.sync || always {
		return r.h.Flush(ctx)
	}
	return nil
}

func (r *srun) send(ev kernel.Event) {
	if r.emit == nil {
		return
	}
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	if err := r.emit(ev); err != nil && r.cancel != nil {
		r.cancel(err)
	}
}

// pause is a pending interrupt with what answering it records.
type pause struct {
	kernel.PendingInterrupt
	key string
}

// pending lists the pauses of the pending step that wait for an answer.
func (r *srun) pendingPauses() []pause {
	var out []pause
	for _, t := range r.pending {
		if _, done := r.results[t.ID]; done {
			continue
		}
		if info, ok := r.open[t.ID]; ok {
			val, _ := json.Marshal(map[string]any{"outcome_unknown": true, "effect": info})
			out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: t.ID + "#unknown", Node: t.Node, TaskID: t.ID, Value: val, Unknown: true}})
			continue
		}
		ps := r.pauses[t.ID]
		if len(ps) == 0 {
			continue
		}
		p := ps[len(ps)-1]
		if p.Key != "" {
			if _, ok := r.keyed[t.ID][p.Key]; !ok {
				out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: t.ID + "#" + p.Key, Node: t.Node, TaskID: t.ID, Value: p.Value}, key: p.Key})
			}
			continue
		}
		if len(r.ordered[t.ID]) <= p.Index {
			out = append(out, pause{PendingInterrupt: kernel.PendingInterrupt{ID: fmt.Sprintf("%s#%d", t.ID, p.Index), Node: t.Node, TaskID: t.ID, Value: p.Value}})
		}
	}
	return out
}

func interrupts(ps []pause) []kernel.PendingInterrupt {
	out := make([]kernel.PendingInterrupt, len(ps))
	for i, p := range ps {
		out[i] = p.PendingInterrupt
	}
	return out
}

// messageEntries turns writes into Message entries for their messages (a
// RemoveAll becomes an empty Compaction) and the other writes.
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
var snapEvery = 16

// lastSnap is the index of the path's last snapshot entry (-1: none).
func lastSnap(path []session.Entry) int {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i].Type == recSnap.Name() {
			return i
		}
	}
	return -1
}

// snapWrites is the channel values a snapshot carries: every channel but
// the messages one (its entries are the log itself). Values are read per
// channel so the messages chain is never materialized for the snapshot.
func snapWrites(state kernel.State, defs []kernel.ChannelDef) []wireWrite {
	var out []wireWrite
	for _, d := range defs {
		if d.Name() == Messages.Name() {
			continue
		}
		if raw, ok := state.Raw(d.Name()); ok {
			out = append(out, wireWrite{Channel: d.Name(), Value: raw})
		}
	}
	return out
}

// schedule computes the next step's tasks (the kernel's rules): a task's
// Goto / Send replaces its edges, the routing node's successors come from
// the route on the new state, plain triggers are deduplicated, sends not.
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
func (a *Agent) sessionRun(ctx context.Context, cfg kernel.Config, in *kernel.Input, emit func(kernel.Event) error) (*kernel.Result, error) {
	if err := in.Err(); err != nil {
		return nil, err
	}
	if cfg.CheckpointID != "" {
		return nil, errors.New("agentkit: sessions have no checkpoints (the log is the history); CheckpointID does not apply")
	}
	reject := a.cfg.multitask == kernel.MultitaskReject
	unlock, err := a.slocks.lock(ctx, cfg.ThreadID, reject)
	if err != nil {
		return nil, err
	}
	defer unlock()
	h, err := a.openSession(ctx, cfg.ThreadID, reject)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	r := a.newRun(h, cfg)
	r.emit, r.cancel = emit, cancel
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	_, resumed := in.Resumed()
	switch {
	case in.IsContinue():
		if r.commitID == "" {
			return nil, fmt.Errorf("thread %q: %w", cfg.ThreadID, kernel.ErrNoThread)
		}
	case !resumed && in.ResumedEach() == nil:
		if err := r.newInput(ctx, in.Writes()); err != nil {
			return nil, err
		}
	default:
		if r.commitID == "" {
			return nil, fmt.Errorf("thread %q: %w", cfg.ThreadID, kernel.ErrNoThread)
		}
		if err := r.resume(ctx, in); err != nil {
			return nil, err
		}
	}
	res, err := r.loop(ctx)
	if err == nil && context.Cause(ctx) != nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	return res, err
}

// sessionEvents streams sessionRun (the run in its own goroutine, a
// buffered pipeline with backpressure; breaking out cancels it).
func (a *Agent) sessionEvents(ctx context.Context, cfg kernel.Config, in *kernel.Input) iter.Seq2[kernel.Event, error] {
	return func(yield func(kernel.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		ch := make(chan kernel.Event, 64)
		var err error
		go func() {
			defer close(ch)
			_, err = a.sessionRun(ctx, cfg, in, func(ev kernel.Event) error {
				select {
				case ch <- ev:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		for ev := range ch {
			if !yield(ev, nil) {
				cancel()
				for range ch {
				}
				return
			}
		}
		if err != nil {
			yield(kernel.Event{}, err)
		}
	}
}

// sessionState is the thread's snapshot read from its session.
func (a *Agent) sessionState(ctx context.Context, thread string) (*kernel.Snapshot, error) {
	h, err := a.cfg.sessions.Open(ctx, SessionID(thread), session.ReadOnly)
	if errors.Is(err, session.ErrNotFound) {
		return nil, kernel.ErrNoThread
	}
	if err != nil {
		return nil, err
	}
	defer h.Close()
	r := a.newRun(h, kernel.Thread(thread))
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	if r.commitID == "" {
		return nil, kernel.ErrNoThread
	}
	snap := &kernel.Snapshot{ThreadID: thread, CheckpointID: r.commitID, Step: r.step, Source: "session", State: r.state,
		Interrupts: interrupts(r.pendingPauses())}
	for _, t := range r.pending {
		snap.Next = append(snap.Next, t.Node)
	}
	return snap, nil
}
