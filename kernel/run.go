package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"

	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/kvstore"
)

// Runnable is a compiled graph, safe for concurrent use. Threads are
// serialized per Runnable (one Invoke per thread at a time), and across
// processes when the saver is a checkpoint.Locker (storesaver);
// WithMultitask picks waiting or refusing.
type Runnable struct {
	g             *Graph
	saver         checkpoint.Saver
	before, after map[string]bool
	limit         int
	workers       int
	multitask     MultitaskStrategy
	durability    Durability
	store         kvstore.Store
	subs          map[string]*Runnable // AddSubgraph nodes, compiled with this saver
	cache         Cache
	upcaster      Upcaster
	locksMu       sync.Mutex
	locks         map[string]*threadLock // reference-counted: freed when unused
}

// MultitaskStrategy is what an Invoke (or UpdateState) does when its
// thread is already running — the "double texting" strategies of
// LangGraph's deployment server, here in the library. Interrupting or
// rolling back the running invocation is the runtime engine's
// (engine.SubmitRequest.Multitask).
type MultitaskStrategy int

const (
	// MultitaskEnqueue waits for the running invocation (default).
	MultitaskEnqueue MultitaskStrategy = iota
	// MultitaskReject fails at once with ErrThreadBusy.
	MultitaskReject
)

var (
	// ErrThreadBusy: the thread is running and the strategy is reject.
	ErrThreadBusy = checkpoint.ErrThreadBusy
	// ErrLeaseLost: the cross-process thread lock was taken over while
	// this invocation held it; its later writes were refused.
	ErrLeaseLost = checkpoint.ErrLeaseLost
)

// WithMultitask sets the strategy for a thread that is already running.
func WithMultitask(s MultitaskStrategy) CompileOption { return func(r *Runnable) { r.multitask = s } }

type threadLock struct {
	mu   sync.Mutex
	refs int
}

// lockThread serializes work on one thread and returns the unlock (false
// when wait is false and the thread is held); the entry is dropped once
// nobody holds or waits for it, so a long-lived process running millions
// of threads keeps no per-thread residue.
func (r *Runnable) lockThread(id string, wait bool) (unlock func(), ok bool) {
	r.locksMu.Lock()
	if r.locks == nil {
		r.locks = map[string]*threadLock{}
	}
	l := r.locks[id]
	if l == nil {
		l = &threadLock{}
		r.locks[id] = l
	}
	l.refs++
	r.locksMu.Unlock()
	drop := func() {
		r.locksMu.Lock()
		if l.refs--; l.refs == 0 {
			delete(r.locks, id)
		}
		r.locksMu.Unlock()
	}
	if !wait {
		if !l.mu.TryLock() {
			drop()
			return nil, false
		}
	} else {
		l.mu.Lock()
	}
	return func() { l.mu.Unlock(); drop() }, true
}

// acquire takes the thread in process, then in the saver (Locker); the
// returned context ends when the saver's lock is lost.
func (r *Runnable) acquire(ctx context.Context, thread string) (context.Context, func(), error) {
	wait := r.multitask == MultitaskEnqueue
	unlock, ok := r.lockThread(thread, wait)
	if !ok {
		return nil, nil, ErrThreadBusy
	}
	lk, isLocker := r.saver.(checkpoint.Locker)
	if !isLocker {
		return ctx, unlock, nil
	}
	lctx, sunlock, err := lk.LockThread(ctx, thread, wait)
	if err != nil {
		unlock()
		return nil, nil, err
	}
	return lctx, func() { sunlock(); unlock() }, nil
}

// leaseErr reports a failure caused by losing the thread lock as such.
func leaseErr(lctx context.Context, err error) error {
	if err != nil && !errors.Is(err, ErrLeaseLost) && errors.Is(context.Cause(lctx), ErrLeaseLost) {
		return fmt.Errorf("%w (%v)", ErrLeaseLost, err)
	}
	return err
}

// Config addresses a thread (and optionally one of its checkpoints).
type Config struct {
	ThreadID string
	// CheckpointID, when set, runs from (or reads) that checkpoint instead
	// of the latest: time travel. New checkpoints branch from it.
	CheckpointID string
	// Context is this invocation's run-time context (LangGraph's
	// context_schema: user id, connections, feature flags): nodes read it
	// with GetRuntime / ContextAs. Never checkpointed — pass it again
	// when resuming.
	Context any
	// Subgraphs streams the events of subgraph nodes too (LangGraph's
	// stream(subgraphs=True)), tagged with Event.Namespace.
	Subgraphs bool
	// Debug also streams EventTask when a task starts (LangGraph's debug
	// stream mode).
	Debug bool
	// Durability overrides the Runnable's (WithDurability; default sync)
	// for this invocation.
	Durability Durability
}

// WithContext returns cfg with the run-time context set.
func (c Config) WithContext(v any) Config { c.Context = v; return c }

// Thread addresses a thread's latest checkpoint.
func Thread(id string) Config { return Config{ThreadID: id} }

// At addresses one checkpoint of the thread.
func (c Config) At(checkpointID string) Config { c.CheckpointID = checkpointID; return c }

// Input starts or resumes a thread. nil continues from the checkpoint:
// recovery after a crash, or past a static interrupt.
type Input struct {
	writes     []Write
	resume     *json.RawMessage
	resumeEach map[string]json.RawMessage
	err        error
}

// Values is new input: the writes are applied (through reducers) and the
// graph runs from START. Pending tasks of the thread are dropped.
func Values(ws ...Write) *Input { return &Input{writes: ws} }

// Resume answers the thread's pending interrupt with v.
func Resume(v any) *Input {
	raw, err := json.Marshal(v)
	rm := json.RawMessage(raw)
	return &Input{resume: &rm, err: err}
}

// ResumeEach answers several pending interrupts by PendingInterrupt.ID.
func ResumeEach(vs map[string]any) *Input {
	in := &Input{resumeEach: map[string]json.RawMessage{}}
	for k, v := range vs {
		raw, err := json.Marshal(v)
		if err != nil {
			in.err = err
		}
		in.resumeEach[k] = raw
	}
	return in
}

// PendingInterrupt is a pause waiting for Resume.
type PendingInterrupt struct {
	// ID addresses the pause in ResumeEach.
	ID     string          `json:"id"`
	Node   string          `json:"node"`
	TaskID string          `json:"task_id,omitempty"`
	Value  json.RawMessage `json:"value,omitempty"`
	// Static is set for WithInterruptBefore/After pauses (no value).
	Static string `json:"static,omitempty"`
	// Unknown is set when a task died inside BeginEffect: resume it with
	// a Reconcile verdict.
	Unknown bool `json:"unknown,omitempty"`
	// Namespace is the path of subgraph tasks ("node:task") the pause
	// comes from; empty for this graph's own nodes. A subgraph's pauses
	// are listed (and resumed) here as if they were the parent's.
	Namespace []string `json:"namespace,omitempty"`
	// parent/sub: for a subgraph's pause, the parent task's pause id and
	// the pause id inside the subgraph; key: an InterruptFor pause.
	parent, sub, key string
}

// Result is the outcome of Invoke / Stream.
type Result struct {
	State        State
	CheckpointID string
	Step         int
	// Interrupts is non-empty when the thread paused.
	Interrupts []PendingInterrupt
}

// Interrupted reports whether the thread paused for a resume.
func (r *Result) Interrupted() bool { return len(r.Interrupts) > 0 }

// EventKind classifies stream events.
type EventKind string

const (
	// EventValues carries the full state after a committed step.
	EventValues EventKind = "values"
	// EventUpdates carries one task's writes.
	EventUpdates EventKind = "updates"
	// EventCustom carries a node's Emit.
	EventCustom EventKind = "custom"
	// EventInterrupt carries the pauses of a stopped thread.
	EventInterrupt EventKind = "interrupt"
	// EventTask marks a task starting (LangGraph's debug "task" event).
	EventTask EventKind = "task"
)

// Event is one stream item.
type Event struct {
	Kind       EventKind
	Step       int
	Node       string
	TaskID     string
	Writes     []Write
	State      State
	Value      json.RawMessage
	Interrupts []PendingInterrupt
	// Cached marks an updates event whose task reused a cached result.
	Cached bool
	// Namespace is the subgraph path ("node:task", ...) of an event from
	// a subgraph (Config.Subgraphs); empty for this graph's own.
	Namespace []string
}

// Errors.
var (
	ErrRecursionLimit = errors.New("kernel: recursion limit reached")
	ErrInvalidUpdate  = errors.New("kernel: invalid update")
	ErrNoThread       = errors.New("kernel: thread has no checkpoint")
	ErrNoInterrupt    = errors.New("kernel: no pending interrupt to resume")
)

// NodeError is a node's failure (after retries).
type NodeError struct {
	Node string
	Err  error
}

func (e *NodeError) Error() string { return fmt.Sprintf("kernel: node %s: %v", e.Node, e.Err) }
func (e *NodeError) Unwrap() error { return e.Err }

type taskResult struct {
	Writes []checkpoint.Write `json:"writes,omitempty"`
	Goto   []string           `json:"goto,omitempty"`
	Send   []checkpoint.Task  `json:"send,omitempty"`
	// Cached: reused from the node cache, the node did not run.
	Cached bool `json:"cached,omitempty"`
	// Parent: a Command.ToParent — the subgraph ends after this step and
	// hands it to its parent.
	Parent *parentCmd `json:"parent,omitempty"`
}

type parentCmd struct {
	Writes []checkpoint.Write `json:"writes,omitempty"`
	Goto   []string           `json:"goto,omitempty"`
}

type interruptRec struct {
	Index int `json:"index"`
	// Key: an InterruptFor pause, answered by key (Index is -1).
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
	When  string          `json:"when,omitempty"` // static: before | after
	// Nested: a subgraph node's pause — the subgraph's own pauses.
	Nested []PendingInterrupt `json:"nested,omitempty"`
}

// Invoke runs the thread to its end or next interrupt.
func (r *Runnable) Invoke(ctx context.Context, cfg Config, in *Input) (*Result, error) {
	return r.Stream(ctx, cfg, in, nil)
}

// Events streams a run as a range-over-func iterator:
//
//	for ev, err := range r.Events(ctx, cfg, in) {
//		if err != nil { ... }      // the run failed (last item)
//	}
//
// The run executes in its own goroutine and hands events through a
// buffered channel, so the loop body always runs on the caller's
// goroutine and a slow consumer applies backpressure to the tasks (the run
// may be up to eventBuffer events ahead of the loop body).
// Breaking out of the loop cancels the run: tasks that already finished
// stay recorded, the others run again on the next Invoke.
func (r *Runnable) Events(ctx context.Context, cfg Config, in *Input) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		events := make(chan Event, eventBuffer)
		done := make(chan error, 1)
		go func() {
			defer close(events)
			_, err := r.Stream(ctx, cfg, in, func(ev Event) error {
				select {
				case events <- ev:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			done <- err
		}()
		for ev := range events {
			if !yield(ev, nil) {
				cancel()
				for range events { // drain so the producer can exit
				}
				<-done
				return
			}
		}
		if err := <-done; err != nil {
			yield(Event{}, err)
		}
	}
}

// eventBuffer is how far a run may get ahead of its stream consumer.
const eventBuffer = 64

// Stream is Invoke reporting events to fn (nil = none), serialized: fn is
// never called concurrently. An fn error cancels the run; tasks that
// already finished stay recorded.
func (r *Runnable) Stream(ctx context.Context, cfg Config, in *Input, fn func(Event) error) (*Result, error) {
	if cfg.ThreadID == "" {
		return nil, errors.New("kernel: Config.ThreadID is required")
	}
	if in != nil && in.err != nil {
		return nil, fmt.Errorf("kernel: input: %w", in.err)
	}
	lctx, release, err := r.acquire(ctx, cfg.ThreadID)
	if err != nil {
		return nil, err
	}
	defer release()
	lctx, buf, err := r.withDurability(lctx, cfg.Durability)
	if err != nil {
		return nil, err
	}
	var lazy *lazySaver
	if buf == nil {
		lctx, lazy = r.withLazy(lctx)
	}
	res, err := r.stream(lctx, cfg, in, fn)
	// held / buffered steps are stored before the thread is released
	ferr := lazy.flush(context.WithoutCancel(lctx))
	if cerr := buf.close(context.WithoutCancel(lctx)); ferr == nil {
		ferr = cerr
	}
	if ferr != nil && err == nil {
		err = ferr
	}
	return res, leaseErr(lctx, err)
}

func (r *Runnable) stream(ctx context.Context, cfg Config, in *Input, fn func(Event) error) (*Result, error) {
	rc := &runCtx{context: cfg.Context, store: r.store, self: r, subgraphs: cfg.Subgraphs, debug: cfg.Debug}
	if outer, ok := ctx.Value(runCtxKey{}).(*runCtx); ok {
		// invoked from inside another graph's node (a sub-agent, a
		// subgraph): what this call leaves unset is inherited
		if rc.context == nil {
			rc.context = outer.context
		}
		if rc.store == nil {
			rc.store = outer.store
		}
	}
	ctx = context.WithValue(ctx, runCtxKey{}, rc)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var emitMu sync.Mutex
	var emitErr error
	emit := func(ev Event) {
		if fn == nil {
			return
		}
		emitMu.Lock()
		defer emitMu.Unlock()
		if emitErr != nil {
			return
		}
		if err := fn(ev); err != nil {
			emitErr = err
			cancel()
		}
	}

	base, err := r.getCheckpoint(ctx, cfg.ThreadID, cfg.CheckpointID)
	if err != nil && !(errors.Is(err, checkpoint.ErrNotFound) && cfg.CheckpointID == "") {
		return nil, err
	}
	var cp *frame
	loaded := false
	// fresh: cp was written by this invocation just now, so it has no
	// records yet (the thread is ours: lock held) — no need to read them
	fresh := false
	switch {
	case in != nil && in.resume == nil && in.resumeEach == nil:
		if cp, err = r.inputCheckpoint(ctx, cfg.ThreadID, base, in.writes); err != nil {
			return nil, err
		}
		fresh = true
		emit(Event{Kind: EventValues, Step: cp.Step, State: cp.state()})
	case base == nil:
		return nil, fmt.Errorf("thread %q: %w", cfg.ThreadID, ErrNoThread)
	default:
		cp, loaded = base, true
		if in != nil {
			if err := r.applyResume(ctx, cp, in); err != nil {
				return nil, err
			}
		}
	}

	for steps := 0; ; steps++ {
		if len(cp.Next) == 0 {
			return &Result{State: cp.state(), CheckpointID: cp.ID, Step: cp.Step}, nil
		}
		if steps >= r.limit {
			return &Result{State: cp.state(), CheckpointID: cp.ID, Step: cp.Step}, ErrRecursionLimit
		}
		var recs []checkpoint.Record
		if !fresh {
			if recs, err = r.sv(ctx).Records(ctx, cp.ThreadID, cp.ID); err != nil {
				return nil, err
			}
		}
		v := viewOf(recs)
		if v.static != nil && !v.staticResumed {
			if !loaded {
				return r.paused(cp, v, emit), nil
			}
			if err := r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{Kind: checkpoint.KindResume, Data: json.RawMessage(`null`)}); err != nil {
				return nil, err
			}
		} else if v.static == nil && slices.ContainsFunc(cp.Next, func(t checkpoint.Task) bool { return !t.Deferred && r.before[t.Node] }) {
			rec := interruptRec{When: "before"}
			if err := r.putRec(ctx, cp, "", checkpoint.KindInterrupt, rec); err != nil {
				return nil, err
			}
			v.static = &rec
			return r.paused(cp, v, emit), nil
		}
		loaded = false

		if err := r.runTasks(ctx, cp, &v, emit, r.limit-steps); err != nil {
			if emitErr != nil {
				return nil, emitErr
			}
			return nil, err
		}
		if emitErr != nil {
			return nil, emitErr
		}
		if v.pendingInterrupts(cp) {
			return r.paused(cp, v, emit), nil
		}
		next, err := r.commit(ctx, cp, &v)
		if err != nil {
			return nil, err
		}
		emit(Event{Kind: EventValues, Step: next.Step, State: next.state()})
		cp, fresh = next, true
		if len(cp.Next) > 0 && slices.ContainsFunc(v.ran, func(n string) bool { return r.after[n] }) {
			rec := interruptRec{When: "after"}
			if err := r.putRec(ctx, cp, "", checkpoint.KindInterrupt, rec); err != nil {
				return nil, err
			}
			nv := view{static: &rec, results: map[string]taskResult{}, interrupts: map[string][]interruptRec{}, resumes: map[string][]json.RawMessage{}}
			return r.paused(cp, nv, emit), nil
		}
	}
}
