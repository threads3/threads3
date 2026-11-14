package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/kvstore"
)

// Runnable is a compiled graph. Threads are serialized per Runnable (one
// Invoke per thread at a time), and across processes when the saver is a
// checkpoint.Locker (storesaver); WithMultitask picks waiting or refusing.
type Runnable struct {
	g             *Graph
	saver         checkpoint.Saver
	dc            *decodeCache // decoded values of cloneable channels
	before, after map[string]bool
	limit         int
	workers       int
	multitask     MultitaskStrategy
	durability    Durability
	store         kvstore.Store
	subs          map[string]*Runnable // AddSubgraph nodes, compiled with this saver
	cache         Cache
	locksMu       sync.Mutex
	locks         map[string]*threadLock // reference-counted: freed when unused
}

// MultitaskStrategy is what an Invoke (or UpdateState) does when its
// thread is already running — the "double texting" strategies of
// LangGraph's deployment server, here in the library. Interrupting or
// rolling back the running invocation is the runtime engine's
// (runtime.SubmitRequest.Multitask).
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
	var cp *checkpoint.Checkpoint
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
		emit(Event{Kind: EventValues, Step: cp.Step, State: State{cache: r.dc, values: cp.Values}})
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
			return &Result{State: State{cache: r.dc, values: cp.Values}, CheckpointID: cp.ID, Step: cp.Step}, nil
		}
		if steps >= r.limit {
			return &Result{State: State{cache: r.dc, values: cp.Values}, CheckpointID: cp.ID, Step: cp.Step}, ErrRecursionLimit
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
		emit(Event{Kind: EventValues, Step: next.Step, State: State{cache: r.dc, values: next.Values}})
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

// view is a checkpoint's records, folded.
type view struct {
	results       map[string]taskResult
	interrupts    map[string][]interruptRec
	resumes       map[string][]json.RawMessage
	keyed         map[string]map[string]json.RawMessage // task → InterruptFor key → answer
	static        *interruptRec
	staticResumed bool
	ran           []string
	// open: a BeginEffect mark without outcome (effect info); reconcile:
	// the verdict given since the last mark.
	open      map[string]json.RawMessage
	reconcile map[string]*Reconcile
	// journal: sub-step results per task (Journal)
	journal map[string]map[string]json.RawMessage
	// step: the result of a step's only task, not stored yet — commit
	// stores it with the next checkpoint (checkpoint.StepCommitter)
	step *pendingStep
}

// pendingStep is a finished task whose result record waits for commit.
type pendingStep struct {
	taskID string
	raw    json.RawMessage
	hooks  []any
	after  []func()
	// noop: no writes, hooks or callbacks — the step may be held
	// (lazySaver) until the invocation's next write
	noop bool
}

func viewOf(recs []checkpoint.Record) view {
	v := view{results: map[string]taskResult{}, interrupts: map[string][]interruptRec{}, resumes: map[string][]json.RawMessage{},
		keyed: map[string]map[string]json.RawMessage{},
		open:  map[string]json.RawMessage{}, reconcile: map[string]*Reconcile{}, journal: map[string]map[string]json.RawMessage{}}
	for _, rec := range recs {
		switch rec.Kind {
		case checkpoint.KindResult:
			var tr taskResult
			if json.Unmarshal(rec.Data, &tr) == nil {
				v.results[rec.TaskID] = tr
			}
		case checkpoint.KindInterrupt:
			var ir interruptRec
			if json.Unmarshal(rec.Data, &ir) != nil {
				continue
			}
			if rec.TaskID == "" {
				v.static = &ir
			} else {
				v.interrupts[rec.TaskID] = append(v.interrupts[rec.TaskID], ir)
			}
		case checkpoint.KindResume:
			if rec.TaskID == "" {
				v.staticResumed = true
			} else {
				v.resumes[rec.TaskID] = append(v.resumes[rec.TaskID], rec.Data)
			}
		case checkpoint.KindResumeKeyed:
			var kr keyedResume
			if json.Unmarshal(rec.Data, &kr) == nil {
				if v.keyed[rec.TaskID] == nil {
					v.keyed[rec.TaskID] = map[string]json.RawMessage{}
				}
				v.keyed[rec.TaskID][kr.Key] = kr.Value
			}
		case checkpoint.KindStarted:
			v.open[rec.TaskID] = rec.Data
			delete(v.reconcile, rec.TaskID)
		case checkpoint.KindAbandoned:
			delete(v.open, rec.TaskID)
		case checkpoint.KindReconcile:
			var r Reconcile
			if json.Unmarshal(rec.Data, &r) == nil {
				delete(v.open, rec.TaskID)
				v.reconcile[rec.TaskID] = &r
			}
		case checkpoint.KindJournal:
			var j journalRec
			if json.Unmarshal(rec.Data, &j) == nil {
				if v.journal[rec.TaskID] == nil {
					v.journal[rec.TaskID] = map[string]json.RawMessage{}
				}
				v.journal[rec.TaskID][j.Key] = j.Value
			}
		}
	}
	return v
}

// unknown reports whether t's last attempt died inside a side effect.
func (v view) unknown(t checkpoint.Task) bool {
	if _, done := v.results[t.ID]; done {
		return false
	}
	_, open := v.open[t.ID]
	return open
}

// keyedResume is the record of an answer to an InterruptFor pause.
type keyedResume struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// waiting reports whether task t waits for a resume value: an ordered
// pause without its answer, or a keyed pause (always the task's latest,
// a task stops at its first unanswered pause) whose key has none.
func (v view) waiting(t checkpoint.Task) bool {
	if _, done := v.results[t.ID]; done {
		return false
	}
	if v.unknown(t) {
		return true
	}
	irs := v.interrupts[t.ID]
	ordered := 0
	for _, ir := range irs {
		if ir.Key == "" {
			ordered++
		}
	}
	if ordered > len(v.resumes[t.ID]) {
		return true
	}
	if n := len(irs); n > 0 && irs[n-1].Key != "" {
		_, answered := v.keyed[t.ID][irs[n-1].Key]
		return !answered
	}
	return false
}

func (v view) pendingInterrupts(cp *checkpoint.Checkpoint) bool {
	return slices.ContainsFunc(cp.Next, v.waiting)
}

func (v view) list(cp *checkpoint.Checkpoint) []PendingInterrupt {
	var out []PendingInterrupt
	if v.static != nil && !v.staticResumed {
		var nodes []string
		for _, t := range cp.Next {
			nodes = append(nodes, t.Node)
		}
		node := ""
		if len(nodes) > 0 {
			node = nodes[0]
		}
		out = append(out, PendingInterrupt{ID: cp.ID + "#" + v.static.When, Node: node, Static: v.static.When})
	}
	for _, t := range cp.Next {
		if v.unknown(t) {
			val, _ := json.Marshal(map[string]any{"outcome_unknown": true, "effect": v.open[t.ID]})
			out = append(out, PendingInterrupt{ID: t.ID + "#unknown", Node: t.Node, TaskID: t.ID, Value: val, Unknown: true})
			continue
		}
		if !v.waiting(t) {
			continue
		}
		irs := v.interrupts[t.ID]
		ir := irs[len(irs)-1]
		if ir.Key != "" {
			out = append(out, PendingInterrupt{ID: t.ID + "#" + ir.Key, Node: t.Node, TaskID: t.ID, Value: ir.Value, key: ir.Key})
			continue
		}
		id := fmt.Sprintf("%s#%d", t.ID, ir.Index)
		if len(ir.Nested) == 0 {
			out = append(out, PendingInterrupt{ID: id, Node: t.Node, TaskID: t.ID, Value: ir.Value})
			continue
		}
		// a subgraph node: its pauses, addressed through this task
		for _, n := range ir.Nested {
			n.Namespace = append([]string{t.Node + ":" + t.ID}, n.Namespace...)
			n.parent, n.sub = id, n.ID
			n.ID = id + "/" + n.ID
			n.TaskID = t.ID
			out = append(out, n)
		}
	}
	return out
}

func (r *Runnable) paused(cp *checkpoint.Checkpoint, v view, emit func(Event)) *Result {
	res := &Result{State: State{cache: r.dc, values: cp.Values}, CheckpointID: cp.ID, Step: cp.Step, Interrupts: v.list(cp)}
	emit(Event{Kind: EventInterrupt, Step: cp.Step, Interrupts: res.Interrupts})
	return res
}

func (r *Runnable) putRec(ctx context.Context, cp *checkpoint.Checkpoint, taskID, kind string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: taskID, Kind: kind, Data: raw})
}

// putResult records a task result, with the task's OnCommit hooks in the
// same transaction.
func (r *Runnable) putResult(ctx context.Context, cp *checkpoint.Checkpoint, taskID string, res *taskResult, hooks []any) error {
	if len(hooks) == 0 {
		return r.putRec(ctx, cp, taskID, checkpoint.KindResult, res)
	}
	if _, ok := r.saver.(checkpoint.Committer); !ok {
		return fmt.Errorf("kernel: task %s used OnCommit but the checkpointer has no transactions", taskID)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return r.sv(ctx).(checkpoint.Committer).PutRecordWith(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: taskID, Kind: checkpoint.KindResult, Data: raw}, hooks)
}

func (r *Runnable) applyResume(ctx context.Context, cp *checkpoint.Checkpoint, in *Input) error {
	recs, err := r.sv(ctx).Records(ctx, cp.ThreadID, cp.ID)
	if err != nil {
		return err
	}
	v := viewOf(recs)
	pending := v.list(cp)
	if len(pending) == 0 {
		return fmt.Errorf("thread %q: %w", cp.ThreadID, ErrNoInterrupt)
	}
	dynamic := 0
	for _, it := range pending {
		if it.Static == "" || it.parent != "" {
			dynamic++
		}
	}
	if in.resumeEach == nil && dynamic > 1 {
		return fmt.Errorf("kernel: %d interrupts pending; use ResumeEach", dynamic)
	}
	nested := map[string]map[string]json.RawMessage{} // task → subgraph pause id → answer
	var nestedOrder []string
	for _, it := range pending {
		if it.Static != "" && it.parent == "" {
			continue // resumed by the loop
		}
		var val json.RawMessage
		switch {
		case in.resumeEach != nil:
			x, ok := in.resumeEach[it.ID]
			if !ok {
				continue
			}
			val = x
		default:
			val = *in.resume
		}
		if it.parent != "" {
			// answered inside the subgraph: the node gets {pause id: answer}
			if nested[it.TaskID] == nil {
				nested[it.TaskID] = map[string]json.RawMessage{}
				nestedOrder = append(nestedOrder, it.TaskID)
			}
			nested[it.TaskID][it.sub] = val
			continue
		}
		kind := checkpoint.KindResume
		switch {
		case it.Unknown:
			var rc Reconcile
			if err := json.Unmarshal(val, &rc); err != nil {
				return fmt.Errorf("kernel: %s needs a Reconcile verdict: %w", it.ID, err)
			}
			kind = checkpoint.KindReconcile
		case it.key != "":
			kind = checkpoint.KindResumeKeyed
			raw, err := json.Marshal(keyedResume{Key: it.key, Value: val})
			if err != nil {
				return err
			}
			val = raw
		}
		if err := r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: it.TaskID, Kind: kind, Data: val}); err != nil {
			return err
		}
	}
	for _, task := range nestedOrder {
		if err := r.putRec(ctx, cp, task, checkpoint.KindResume, nested[task]); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runnable) inputCheckpoint(ctx context.Context, thread string, base *checkpoint.Checkpoint, ws []Write) (*checkpoint.Checkpoint, error) {
	vals := map[string]json.RawMessage{}
	step, parent := 0, ""
	if base != nil {
		vals, step, parent = base.Values, base.Step+1, base.ID
	}
	cws, err := toCk(ws)
	if err != nil {
		return nil, err
	}
	vals, err = r.apply(vals, [][]checkpoint.Write{cws})
	if err != nil {
		return nil, err
	}
	next, err := r.schedule(step, []ranTask{{node: START}}, State{cache: r.dc, values: vals})
	if err != nil {
		return nil, err
	}
	cp := &checkpoint.Checkpoint{ThreadID: thread, ID: id.New("ckpt"), ParentID: parent, Step: step, Source: checkpoint.SourceInput, Values: vals, Next: next, CreatedAt: time.Now().UTC()}
	return cp, r.putCheckpoint(ctx, cp, base)
}

// apply folds write groups (one per task, in order) into vals.
func (r *Runnable) apply(vals map[string]json.RawMessage, groups [][]checkpoint.Write) (map[string]json.RawMessage, error) {
	out := make(map[string]json.RawMessage, len(vals))
	for k, v := range vals {
		out[k] = v
	}
	written := map[string]bool{}
	for _, ws := range groups {
		for _, w := range ws {
			ch := r.g.channels[w.Channel]
			if ch == nil {
				return nil, fmt.Errorf("%w: unknown channel %q", ErrInvalidUpdate, w.Channel)
			}
			if written[w.Channel] && !ch.reduced() {
				return nil, fmt.Errorf("%w: channel %q written twice in one step without a reducer", ErrInvalidUpdate, w.Channel)
			}
			old, has := out[w.Channel]
			nv, err := ch.reduce(r.dc, old, has, w.Value)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidUpdate, err)
			}
			out[w.Channel] = nv
			written[w.Channel] = true
		}
	}
	return out, nil
}

type ranTask struct {
	node string
	res  taskResult
}

// schedule computes the tasks of step from the tasks that just ran.
func (r *Runnable) schedule(step int, ran []ranTask, st State) (tasks []checkpoint.Task, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("kernel: route panicked: %v", p)
		}
	}()
	seen := map[string]bool{}
	var out []checkpoint.Task
	add := func(from, node string) error {
		if node == END {
			return nil
		}
		if r.g.nodes[node] == nil {
			return fmt.Errorf("kernel: %s routed to unknown node %q", from, node)
		}
		if !seen[node] {
			seen[node] = true
			out = append(out, checkpoint.Task{Node: node})
		}
		return nil
	}
	send := func(from string, s checkpoint.Task) error {
		if r.g.nodes[s.Node] == nil {
			return fmt.Errorf("kernel: %s sent to unknown node %q", from, s.Node)
		}
		out = append(out, checkpoint.Task{Node: s.Node, Writes: s.Writes})
		return nil
	}
	for _, t := range ran {
		if t.res.Parent != nil {
			continue
		}
		if len(t.res.Goto) > 0 || len(t.res.Send) > 0 {
			for _, n := range t.res.Goto {
				if err := add(t.node, n); err != nil {
					return nil, err
				}
			}
			for _, s := range t.res.Send {
				if err := send(t.node, s); err != nil {
					return nil, err
				}
			}
			continue
		}
		for _, to := range r.g.edges[t.node] {
			if err := add(t.node, to); err != nil {
				return nil, err
			}
		}
		for _, b := range r.g.branches[t.node] {
			if b.route != nil {
				to := b.route(st)
				if len(b.targets) > 0 && !slices.Contains(b.targets, to) {
					return nil, fmt.Errorf("kernel: route from %s returned %q, not one of %v", t.node, to, b.targets)
				}
				if err := add(t.node, to); err != nil {
					return nil, err
				}
				continue
			}
			for _, s := range b.send(st) {
				if len(b.targets) > 0 && !slices.Contains(b.targets, s.Node) {
					return nil, fmt.Errorf("kernel: send from %s addressed %q, not one of %v", t.node, s.Node, b.targets)
				}
				ws, err := toCk(s.Update)
				if err != nil {
					return nil, err
				}
				if err := send(t.node, checkpoint.Task{Node: s.Node, Writes: ws}); err != nil {
					return nil, err
				}
			}
		}
	}
	return r.finishTasks(step, out), nil
}

// finishTasks numbers a step's tasks and holds deferred nodes' tasks back
// while any other task is pending.
func (r *Runnable) finishTasks(step int, out []checkpoint.Task) []checkpoint.Task {
	others := slices.ContainsFunc(out, func(t checkpoint.Task) bool { return !r.g.nodes[t.Node].deferred })
	for i := range out {
		out[i].ID = fmt.Sprintf("%d:%s:%d", step, out[i].Node, i)
		out[i].Deferred = others && r.g.nodes[out[i].Node].deferred
	}
	return out
}

// runTasks runs every unfinished, non-waiting task of cp concurrently (at
// most r.workers at a time) and records each outcome as it ends. The first
// failure cancels the step's other tasks (errgroup-style); outcomes that
// were already recorded stay.
func (r *Runnable) runTasks(ctx context.Context, cp *checkpoint.Checkpoint, v *view, emit func(Event), left int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var sem chan struct{}
	if r.workers > 0 {
		sem = make(chan struct{}, r.workers)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	var todo []checkpoint.Task
	for _, t := range cp.Next {
		if _, done := v.results[t.ID]; !done && !v.waiting(t) && !t.Deferred {
			todo = append(todo, t)
		}
	}
	// a step's only task: its result is stored with the next checkpoint
	var ps *pendingStep
	if _, ok := r.saver.(checkpoint.StepCommitter); ok && len(todo) == 1 && len(cp.Next) == 1 {
		ps = &pendingStep{}
	}
	for _, t := range todo {
		answers := taskAnswers{resumes: v.resumes[t.ID], keyed: v.keyed[t.ID], reconcile: v.reconcile[t.ID], journal: v.journal[t.ID], left: left}
		wg.Go(func() {
			if sem != nil {
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					return
				}
			}
			if rc, _ := ctx.Value(runCtxKey{}).(*runCtx); rc != nil && rc.debug {
				emit(Event{Kind: EventTask, Step: cp.Step, Node: t.Node, TaskID: t.ID})
			}
			res, ir, err := r.runTask(ctx, cp, t, answers, emit, ps)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				if firstErr == nil {
					firstErr = err
					cancel(err)
				}
			case ir != nil:
				v.interrupts[t.ID] = append(v.interrupts[t.ID], *ir)
			default:
				v.results[t.ID] = *res
				emit(Event{Kind: EventUpdates, Step: cp.Step, Node: t.Node, TaskID: t.ID, Writes: fromCk(res.Writes), Cached: res.Cached})
			}
		})
	}
	wg.Wait()
	if ps != nil && ps.taskID != "" {
		v.step = ps
	}
	if firstErr == nil && context.Cause(ctx) != nil {
		return context.Cause(ctx) // the run was cancelled while tasks waited for a slot
	}
	return firstErr
}

// taskAnswers is what a task's earlier attempts left it: answers to its
// pauses (ordered and keyed), a reconcile verdict and journaled sub-steps.
type taskAnswers struct {
	left      int // supersteps left before ErrRecursionLimit (TaskInfo.StepsLeft)
	resumes   []json.RawMessage
	keyed     map[string]json.RawMessage
	reconcile *Reconcile
	journal   map[string]json.RawMessage
}

func (r *Runnable) runTask(ctx context.Context, cp *checkpoint.Checkpoint, t checkpoint.Task, ans taskAnswers, emit func(Event), ps *pendingStep) (*taskResult, *interruptRec, error) {
	n := r.g.nodes[t.Node]
	st := State{cache: r.dc, values: cp.Values}
	if len(t.Writes) > 0 {
		st = st.With(fromCk(t.Writes)...)
	}
	reconcile := ans.reconcile
	answered := len(ans.resumes) > 0 || len(ans.keyed) > 0
	var ckey string
	if n.cache != nil && r.cache != nil && !answered && reconcile == nil {
		ckey = cacheKey(t.Node, n.cache, st)
		if raw, ok, err := r.cache.Get(ctx, ckey); err == nil && ok {
			var res taskResult
			if json.Unmarshal(raw, &res) == nil {
				res.Cached = true
				return &res, nil, r.putResult(context.WithoutCancel(ctx), cp, t.ID, &res, nil)
			}
		}
	}
	p := n.retry
	wait := p.InitialInterval
	if wait <= 0 {
		wait = 500 * time.Millisecond
	}
	for attempt := 1; ; attempt++ {
		tc := &taskCtx{info: TaskInfo{ThreadID: cp.ThreadID, CheckpointID: cp.ID, TaskID: t.ID, Node: t.Node, Step: cp.Step, Attempt: attempt, StepsLeft: ans.left},
			resumes: ans.resumes, keyed: ans.keyed, emit: emit, reconcile: reconcile,
			begin: func(info json.RawMessage) error {
				return r.sv(ctx).PutRecord(ctx, cp.ThreadID, cp.ID, checkpoint.Record{TaskID: t.ID, Kind: checkpoint.KindStarted, Data: info})
			},
			journal: ans.journal,
			record: func(key string, value json.RawMessage) error {
				return r.putRec(context.WithoutCancel(ctx), cp, t.ID, checkpoint.KindJournal, journalRec{Key: key, Value: value})
			}}
		cmd, err := callNode(context.WithValue(ctx, taskCtxKey{}, tc), n.fn, st)
		if err != nil && tc.began && ctx.Err() == nil {
			// a known failure (or a pause) after BeginEffect: close the mark so
			// the task may run again; a cancellation leaves it unknown
			if cerr := r.sv(ctx).PutRecord(context.WithoutCancel(ctx), cp.ThreadID, cp.ID, checkpoint.Record{TaskID: t.ID, Kind: checkpoint.KindAbandoned, Data: json.RawMessage(`null`)}); cerr != nil {
				return nil, nil, cerr
			}
		}
		reconcile = nil // a verdict applies to the first attempt only
		if ie, ok := asInterrupt(err); ok {
			rec := interruptRec{Index: ie.index, Key: ie.key, Value: ie.value, Nested: ie.nested}
			return nil, &rec, r.putRec(context.WithoutCancel(ctx), cp, t.ID, checkpoint.KindInterrupt, rec)
		}
		if err == nil {
			res, err := resultOf(cmd)
			if err == nil && res.Parent != nil && ctx.Value(asSubgraphKey{}) != r {
				err = errors.New("Command.ToParent outside a subgraph")
			}
			if err != nil {
				return nil, nil, &NodeError{Node: t.Node, Err: err}
			}
			if ps != nil {
				// recorded by commit, with the next checkpoint
				raw, err := json.Marshal(res)
				if err != nil {
					return nil, nil, err
				}
				*ps = pendingStep{taskID: t.ID, raw: raw, hooks: tc.hooks, after: tc.after,
					noop: len(res.Writes) == 0 && len(tc.hooks) == 0 && len(tc.after) == 0}
			} else {
				// a finished task is recorded even when its step is being cancelled
				if err := r.putResult(context.WithoutCancel(ctx), cp, t.ID, res, tc.hooks); err != nil {
					return nil, nil, err
				}
				for _, fn := range tc.after {
					fn()
				}
			}
			// results with OnCommit hooks or interrupt answers are never cached
			// (their domain writes and human input belong to this task)
			if ckey != "" && len(tc.hooks) == 0 && len(tc.resumes) == 0 {
				if raw, err := json.Marshal(res); err == nil {
					_ = r.cache.Put(context.WithoutCancel(ctx), ckey, raw, n.cache.TTL)
				}
			}
			return res, nil, nil
		}
		if ctx.Err() != nil || attempt >= p.MaxAttempts || (p.RetryOn != nil && !p.RetryOn(err)) {
			return nil, nil, &NodeError{Node: t.Node, Err: err}
		}
		select {
		case <-ctx.Done():
			return nil, nil, &NodeError{Node: t.Node, Err: ctx.Err()}
		case <-time.After(wait):
		}
		f := p.BackoffFactor
		if f <= 0 {
			f = 2
		}
		maxWait := p.MaxInterval
		if maxWait <= 0 {
			maxWait = 30 * time.Second
		}
		wait = min(time.Duration(float64(wait)*f), maxWait)
	}
}

func callNode(ctx context.Context, fn Node, st State) (cmd *Command, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return fn(ctx, st)
}

func asInterrupt(err error) (*interruptErr, bool) {
	var ie *interruptErr
	ok := errors.As(err, &ie)
	return ie, ok
}

func resultOf(cmd *Command) (*taskResult, error) {
	res := &taskResult{}
	if cmd == nil {
		return res, nil
	}
	ws, err := toCk(cmd.Update)
	if err != nil {
		return nil, err
	}
	if cmd.ToParent {
		if len(cmd.Send) > 0 {
			return nil, errors.New("a Command to the parent graph cannot Send")
		}
		res.Parent = &parentCmd{Writes: ws, Goto: cmd.Goto}
		return res, nil
	}
	res.Writes, res.Goto = ws, cmd.Goto
	for _, s := range cmd.Send {
		sw, err := toCk(s.Update)
		if err != nil {
			return nil, err
		}
		res.Send = append(res.Send, checkpoint.Task{Node: s.Node, Writes: sw})
	}
	return res, nil
}

// commit applies cp's task results in task order and stores the next
// checkpoint.
func (r *Runnable) commit(ctx context.Context, cp *checkpoint.Checkpoint, v *view) (*checkpoint.Checkpoint, error) {
	var groups [][]checkpoint.Write
	var ran []ranTask
	var held []checkpoint.Task // deferred tasks carried to the next step
	for _, t := range cp.Next {
		if t.Deferred {
			held = append(held, t)
			continue
		}
		res := v.results[t.ID]
		groups = append(groups, res.Writes)
		ran = append(ran, ranTask{node: t.Node, res: res})
		v.ran = append(v.ran, t.Node)
	}
	vals, err := r.apply(cp.Values, groups)
	if err != nil {
		return nil, err
	}
	next, err := r.schedule(cp.Step+1, ran, State{cache: r.dc, values: vals})
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(ran, func(t ranTask) bool { return t.res.Parent != nil }) {
		next, held = nil, nil // handed to the parent graph: the subgraph ends
	}
	if len(held) > 0 {
		for _, h := range held {
			// a plain trigger of a node already scheduled again joins it
			if len(h.Writes) == 0 && slices.ContainsFunc(next, func(t checkpoint.Task) bool { return t.Node == h.Node && len(t.Writes) == 0 }) {
				continue
			}
			next = append(next, checkpoint.Task{Node: h.Node, Writes: h.Writes})
		}
		next = r.finishTasks(cp.Step+1, next)
	}
	n := &checkpoint.Checkpoint{ThreadID: cp.ThreadID, ID: id.New("ckpt"), ParentID: cp.ID, Step: cp.Step + 1, Source: checkpoint.SourceLoop, Values: vals, Next: next, CreatedAt: time.Now().UTC()}
	if ps := v.step; ps != nil {
		v.step = nil
		if err := r.putCheckpointWith(context.WithoutCancel(ctx), n, cp, ps); err != nil {
			return nil, err
		}
		for _, fn := range ps.after {
			fn()
		}
		return n, nil
	}
	return n, r.putCheckpoint(ctx, n, cp)
}
