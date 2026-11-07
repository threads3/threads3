package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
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
}

type taskCtxKey struct{}

type taskCtx struct {
	info    TaskInfo
	mu      sync.Mutex
	resumes []json.RawMessage
	next    int
	emit    func(Event)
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
	index int
	value json.RawMessage
}

func (e *interruptErr) Error() string { return fmt.Sprintf("kernel: interrupted (#%d)", e.index) }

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
	var out T
	raw, err := Interrupt(ctx, value)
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
