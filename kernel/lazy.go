package kernel

import (
	"context"
	"sync"

	"github.com/threads3/framework/kernel/checkpoint"
)

// lazySaver is one invocation's view of a StepCommitter saver: a step
// that changed nothing (a one-task step without writes, OnCommit hooks or
// after-commit callbacks — a middleware hook that had nothing to do) is
// not stored on its own; it is stored in the transaction of the next
// write of the invocation, or when the invocation ends. A crash loses at
// most such steps, which then run again (they changed nothing). Every
// write goes through PutSteps with the held steps first, so the stored
// order never changes; reads store the held steps first.
type lazySaver struct {
	owner *Runnable // the invocation's Runnable (nested graphs install their own)
	inner checkpoint.Saver
	sc    checkpoint.StepCommitter
	mu    sync.Mutex
	held  []checkpoint.StepWrite
}

type lazyKey struct{}

// withLazy installs a lazy view of r's saver for one invocation (nil when
// the saver cannot store several steps at once).
func (r *Runnable) withLazy(ctx context.Context) (context.Context, *lazySaver) {
	sc, ok := r.saver.(checkpoint.StepCommitter)
	if !ok {
		return ctx, nil
	}
	l := &lazySaver{owner: r, inner: r.saver, sc: sc}
	return context.WithValue(ctx, lazyKey{}, l), l
}

// sv is the saver an invocation writes through: its lazy view, else r's.
func (r *Runnable) sv(ctx context.Context) checkpoint.Saver {
	if b, ok := ctx.Value(bufKey{}).(*bufSaver); ok && b.owner == r {
		return b
	}
	if l, ok := ctx.Value(lazyKey{}).(*lazySaver); ok && l.owner == r {
		return l
	}
	return r.saver
}

// hold keeps a step that changed nothing for the next write.
func (l *lazySaver) hold(st checkpoint.StepWrite) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = append(l.held, st)
}

// put stores the held steps then steps, in one transaction; on failure
// the held ones stay held.
func (l *lazySaver) put(ctx context.Context, steps ...checkpoint.StepWrite) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	all := append(append([]checkpoint.StepWrite(nil), l.held...), steps...)
	if len(all) == 0 {
		return nil
	}
	if err := l.sc.PutSteps(ctx, all); err != nil {
		return err
	}
	l.held = nil
	return nil
}

// flush stores the held steps (nil-safe).
func (l *lazySaver) flush(ctx context.Context) error {
	if l == nil {
		return nil
	}
	return l.put(ctx)
}

func (l *lazySaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	return l.put(ctx, checkpoint.StepWrite{Next: &cp})
}

func (l *lazySaver) PutRecord(ctx context.Context, threadID, checkpointID string, r checkpoint.Record) error {
	return l.put(ctx, checkpoint.StepWrite{ThreadID: threadID, CheckpointID: checkpointID, Record: &r})
}

func (l *lazySaver) PutRecordWith(ctx context.Context, threadID, checkpointID string, r checkpoint.Record, hooks []any) error {
	return l.put(ctx, checkpoint.StepWrite{ThreadID: threadID, CheckpointID: checkpointID, Record: &r, Hooks: hooks})
}

func (l *lazySaver) PutSteps(ctx context.Context, steps []checkpoint.StepWrite) error {
	return l.put(ctx, steps...)
}

func (l *lazySaver) Get(ctx context.Context, threadID, id string) (*checkpoint.Checkpoint, error) {
	if err := l.flush(ctx); err != nil {
		return nil, err
	}
	return l.inner.Get(ctx, threadID, id)
}

func (l *lazySaver) List(ctx context.Context, threadID string, limit int) ([]checkpoint.Checkpoint, error) {
	if err := l.flush(ctx); err != nil {
		return nil, err
	}
	return l.inner.List(ctx, threadID, limit)
}

func (l *lazySaver) Records(ctx context.Context, threadID, checkpointID string) ([]checkpoint.Record, error) {
	if err := l.flush(ctx); err != nil {
		return nil, err
	}
	return l.inner.Records(ctx, threadID, checkpointID)
}

func (l *lazySaver) DeleteThread(ctx context.Context, threadID string) error {
	if err := l.flush(ctx); err != nil {
		return err
	}
	return l.inner.DeleteThread(ctx, threadID)
}

var (
	_ checkpoint.Committer     = (*lazySaver)(nil)
	_ checkpoint.StepCommitter = (*lazySaver)(nil)
)
