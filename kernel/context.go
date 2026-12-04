package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/threads3/threads3/kernel/kvstore"
)

// TaskInfo identifies the task a node runs in. (ThreadID, CheckpointID,
// TaskID) is stable across crash recovery and retries — use it as an
// idempotency key for side effects.
type TaskInfo struct {
	ThreadID     string
	CheckpointID string
	TaskID       string
	Node         string
	Step         int
	// Attempt is 1-based (retries increment it).
	Attempt int
	// StepsLeft is how many supersteps the invocation may still run
	// before ErrRecursionLimit (LangGraph's remaining_steps managed
	// channel): a node can stop looping early instead of hitting it.
	StepsLeft int
}

type taskCtxKey struct{}

type taskCtx struct {
	info       TaskInfo
	mu         sync.Mutex
	resumes    []json.RawMessage
	keyed      map[string]json.RawMessage // InterruptFor answers by key
	next       int
	emit       func(Event)
	reconcile  *Reconcile
	begin      func(info json.RawMessage) error
	began      bool
	hooks      []any
	after      []func()
	journal    map[string]json.RawMessage
	record     func(key string, value json.RawMessage) error
	journalRun func(context.Context, string, func() (json.RawMessage, error)) (json.RawMessage, error)
}

type journalRec struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// Journal runs one sub-step of the running task at most once: fn's
// result is recorded durably under key, and a re-run of the task (after
// an interrupt, a retry or a crash) gets the recorded result instead of
// calling fn again — LangGraph's functional-API task durability, for
// nodes that do several side effects (a script calling tools). A failing
// fn records nothing. Keys must be stable across re-runs (e.g. a counter
// of the node's own calls).
func Journal(ctx context.Context, key string, fn func() (json.RawMessage, error)) (json.RawMessage, error) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return fn()
	}
	tc.mu.Lock()
	v, done := tc.journal[key]
	tc.mu.Unlock()
	if done {
		return v, nil
	}
	run := fn
	if tc.journalRun != nil {
		run = func() (json.RawMessage, error) { return tc.journalRun(ctx, key, fn) }
	}
	v, err := run()
	if err != nil {
		return nil, err
	}
	if v == nil {
		v = json.RawMessage("null")
	}
	if tc.journalRun == nil {
		if err := tc.record(key, v); err != nil {
			return nil, err
		}
	}
	tc.mu.Lock()
	if tc.journal == nil {
		tc.journal = map[string]json.RawMessage{}
	}
	tc.journal[key] = v
	tc.mu.Unlock()
	return v, nil
}

// OnCommit registers fn to run inside the transaction that records the
// running task's outcome: domain writes (rows, events) then commit
// exactly when the task does — never for a failed, retried or interrupted
// attempt. Tx is the checkpointer's transaction type (store.Tx for
// checkpoint/storesaver); a checkpointer without transactions fails the
// task.
func OnCommit[Tx any](ctx context.Context, fn func(ctx context.Context, tx Tx) error) {
	if tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx); ok {
		tc.mu.Lock()
		tc.hooks = append(tc.hooks, fn)
		tc.mu.Unlock()
	}
}

// AfterCommit registers fn to run once the running task's outcome is
// recorded (after its OnCommit transaction committed): notify watchers of
// rows the task wrote. It never runs for a failed, retried or interrupted
// attempt, and does not run again when the result is replayed.
func AfterCommit(ctx context.Context, fn func()) {
	if tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx); ok {
		tc.mu.Lock()
		tc.after = append(tc.after, fn)
		tc.mu.Unlock()
	}
}

// Reconcile is the human verdict on a side effect whose outcome is
// unknown (the process died between BeginEffect and the task's result).
type Reconcile struct {
	// Applied: the effect took place; BeginEffect returns it so the node
	// reports the outcome instead of repeating the effect. False = run it
	// again.
	Applied bool   `json:"applied"`
	Note    string `json:"note,omitempty"`
}

// BeginEffect durably marks that the running task is about to perform a
// side effect that must not run twice (send a mail, charge a card). If the
// process dies before the task's outcome is recorded, recovery does not
// re-run the task: the thread pauses with an outcome-unknown interrupt
// (PendingInterrupt.Unknown, Value {"outcome_unknown":true,"effect":info})
// answered with Resume(Reconcile{...}). When the verdict is Applied, the
// re-run node gets it here and must skip the effect.
//
// Effects that are idempotent (pass TaskInfo as the idempotency key) do
// not need it. Errors and interrupts after BeginEffect close the mark
// (a known failure re-runs); a cancelled context leaves it open.
func BeginEffect(ctx context.Context, info any) (Reconcile, error) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return Reconcile{}, fmt.Errorf("kernel: BeginEffect called outside a node")
	}
	tc.mu.Lock()
	r := tc.reconcile
	tc.reconcile = nil
	tc.mu.Unlock()
	if r != nil && r.Applied {
		return *r, nil
	}
	raw, err := json.Marshal(info)
	if err != nil {
		return Reconcile{}, fmt.Errorf("kernel: effect info: %w", err)
	}
	if err := tc.begin(raw); err != nil {
		return Reconcile{}, err
	}
	tc.mu.Lock()
	tc.began = true
	tc.mu.Unlock()
	return Reconcile{}, nil
}

type runCtxKey struct{}

// runCtx is one invocation's run-time values.
type runCtx struct {
	context any
	store   kvstore.Store
	self    *Runnable // the graph being invoked (subgraph nodes find theirs)
	// subgraphs: forward subgraph events into this invocation's stream
	subgraphs bool
	debug     bool
}

// Runtime is what a node may use besides the state (LangGraph's Runtime):
// the invocation's context, the graph's long-term store and the task's
// identity. Custom stream events go through Emit.
type Runtime struct {
	// Context is Config.Context of the invocation (nil when none).
	Context any
	// Store is the store the graph was compiled with (WithStore), or nil.
	Store kvstore.Store
	// Task is the running task (zero outside a node).
	Task TaskInfo
}

// GetRuntime returns the runtime of the invocation ctx belongs to (ok =
// inside an Invoke/Stream; Task is set inside a node). Contexts derived
// from a node's ctx — tools, sub-agents — see it too.
func GetRuntime(ctx context.Context) (Runtime, bool) {
	rc, ok := ctx.Value(runCtxKey{}).(*runCtx)
	if !ok {
		return Runtime{}, false
	}
	rt := Runtime{Context: rc.context, Store: rc.store}
	rt.Task, _ = Info(ctx)
	return rt, true
}

// ContextAs returns the invocation's context as T (ok = set and of type T).
func ContextAs[T any](ctx context.Context) (T, bool) {
	rt, _ := GetRuntime(ctx)
	v, ok := rt.Context.(T)
	return v, ok
}

// Info returns the running task's identity (ok = called inside a node).
func Info(ctx context.Context) (TaskInfo, bool) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return TaskInfo{}, false
	}
	return tc.info, true
}

type interruptErr struct {
	index  int
	key    string
	value  json.RawMessage
	nested []PendingInterrupt
}

func (e *interruptErr) Error() string {
	if e.key != "" {
		return fmt.Sprintf("kernel: interrupted (%s)", e.key)
	}
	return fmt.Sprintf("kernel: interrupted (#%d)", e.index)
}

// Interrupt pauses the thread for a human (LangGraph's interrupt()): the
// first time it returns an error the node must return as is; the thread
// stops with value in Result.Interrupts. Resuming re-runs the node from
// the start and the same Interrupt call returns the resume value. Several
// calls in one node are matched by order.
func Interrupt(ctx context.Context, value any) (json.RawMessage, error) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return nil, fmt.Errorf("kernel: Interrupt called outside a node")
	}
	tc.mu.Lock()
	idx := tc.next
	tc.next++
	tc.mu.Unlock()
	if idx < len(tc.resumes) {
		return tc.resumes[idx], nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("kernel: interrupt value: %w", err)
	}
	return nil, &interruptErr{index: idx, value: raw}
}

// InterruptAs is Interrupt decoding the resume value into T.
func InterruptAs[T any](ctx context.Context, value any) (T, error) {
	return decodeResume[T](Interrupt(ctx, value))
}

// InterruptFor is Interrupt matched by key instead of by order: the
// answer given to the pause keyed key is returned to every later
// InterruptFor(key) of the task. A node whose pauses may be skipped when
// it runs again — sub-steps answered from the Journal, calls a host
// answers from its own records — keys each pause by a stable id (e.g. the
// tool call id), so an answer always reaches the pause it was given for.
func InterruptFor(ctx context.Context, key string, value any) (json.RawMessage, error) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok {
		return nil, fmt.Errorf("kernel: Interrupt called outside a node")
	}
	if key == "" {
		return nil, fmt.Errorf("kernel: InterruptFor needs a key")
	}
	tc.mu.Lock()
	v, done := tc.keyed[key]
	tc.mu.Unlock()
	if done {
		return v, nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("kernel: interrupt value: %w", err)
	}
	return nil, &interruptErr{index: -1, key: key, value: raw}
}

// InterruptForAs is InterruptFor decoding the resume value into T.
func InterruptForAs[T any](ctx context.Context, key string, value any) (T, error) {
	return decodeResume[T](InterruptFor(ctx, key, value))
}

func decodeResume[T any](raw json.RawMessage, err error) (T, error) {
	var out T
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("kernel: resume value: %w", err)
	}
	return out, nil
}

// IsInterrupt reports whether err is (or wraps) an Interrupt pause.
func IsInterrupt(err error) bool {
	_, ok := asInterrupt(err)
	return ok
}

// Emit streams a custom event from a node (never persisted).
func Emit(ctx context.Context, value any) {
	tc, ok := ctx.Value(taskCtxKey{}).(*taskCtx)
	if !ok || tc.emit == nil {
		return
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return
	}
	tc.emit(Event{Kind: EventCustom, Step: tc.info.Step, Node: tc.info.Node, TaskID: tc.info.TaskID, Value: raw})
}
