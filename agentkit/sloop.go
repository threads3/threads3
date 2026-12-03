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
	"github.com/threads3/threads3/session"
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
