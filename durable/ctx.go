package durable

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/log"
)

// Ctx is the deterministic context of a durable workflow. It implements
// context.Context; durable operation keys are scoped by the Go calls that
// created the context.
type durableContextKey struct{}

type Ctx struct {
	ctx   context.Context
	ex    *execution
	scope string
}

// Deadline implements context.Context.
func (c Ctx) Deadline() (time.Time, bool) {
	if c.ctx == nil {
		return time.Time{}, false
	}
	return c.ctx.Deadline()
}

// Done implements context.Context.
func (c Ctx) Done() <-chan struct{} {
	if c.ctx == nil {
		return nil
	}
	return c.ctx.Done()
}

// Err implements context.Context.
func (c Ctx) Err() error {
	if c.ctx == nil {
		return nil
	}
	return c.ctx.Err()
}

// Value implements context.Context.
func (c Ctx) Value(key any) any {
	if _, ok := key.(durableContextKey); ok {
		return c
	}
	if c.ctx == nil {
		return nil
	}
	return c.ctx.Value(key)
}

// WithContext returns a copy of c carrying ctx as its ordinary context while
// preserving the durable execution and operation scope. It is for framework
// runtime metadata propagation; workflow code must keep the replacement
// deterministic across replay.
func (c Ctx) WithContext(ctx context.Context) Ctx {
	c.ctx = ctx
	return c
}

// WithValue returns a copy of c carrying key/value in its ordinary context.
// The durable operation scope is unchanged. Values are run-time metadata, not
// execution state, so workflow code must keep them deterministic across replay.
func (c Ctx) WithValue(key, value any) Ctx {
	if c.ctx == nil {
		return c
	}
	c.ctx = context.WithValue(c.ctx, key, value)
	return c
}

func (c Ctx) valid() bool { return c.ctx != nil && c.ex != nil }

func (c Ctx) key(name string) (string, error) {
	if !c.valid() {
		return "", errOutsideRun
	}
	return c.ex.nextKey(c.scope, name)
}

type futureBase struct {
	done     chan struct{}
	scope    string
	pause    *pauseSignal
	err      error
	consumed atomic.Bool
}

// Future is the result of a durable Go call.
type Future[T any] struct {
	base  *futureBase
	value *T
}

// Wait blocks until the concurrent work finishes. If that work is paused,
// Wait propagates the pause to the workflow; otherwise it returns the
// recorded or freshly computed result.
func (f *Future[T]) Wait() (T, error) {
	<-f.base.done
	if f.base.pause != nil {
		panic(*f.base.pause)
	}
	f.base.consumed.Store(true)
	return *f.value, f.base.err
}

// Go runs fn concurrently. The child scope key is allocated when Go is
// called, so re-play is deterministic when workflow code declares the same
// Go calls in the same order. Futures may be waited where their result is
// needed; an unobserved error or pause is surfaced by Run at the end of
// the workflow.
func Go[T any](c Ctx, name string, fn func(Ctx) (T, error)) Future[T] {
	if fn == nil {
		panic(systemf(errors.New("durable: nil Go workflow")))
	}
	if err := c.Err(); err != nil {
		base := &futureBase{done: make(chan struct{}), err: systemf(err)}
		close(base.done)
		return Future[T]{base: base, value: new(T)}
	}
	key, err := c.key(name)
	if err != nil {
		panic(systemf(err))
	}
	if err := c.ex.encounter(key, "go"); err != nil {
		panic(systemf(err))
	}
	if _, ok := c.ex.goData(key); !ok {
		e, err := log.Go.New(log.GoData{Key: key})
		if err != nil {
			panic(systemf(err))
		}
		if err := c.ex.appendRecord(context.WithoutCancel(c), e, false); err != nil {
			panic(systemf(err))
		}
	}
	f := Future[T]{base: &futureBase{done: make(chan struct{}), scope: key}, value: new(T)}
	c.ex.track(f.base)
	child := Ctx{ctx: c.ctx, ex: c.ex, scope: key}
	run := func() {
		defer close(f.base.done)
		defer func() {
			if r := recover(); r != nil {
				switch v := r.(type) {
				case pauseSignal:
					f.base.pause = &v
				case error:
					f.base.err = v
				default:
					f.base.err = &PanicError{Value: v}
				}
			}
		}()
		v, err := fn(child)
		if err != nil && !isSystemError(err) {
			var ue *userError
			if !errors.As(err, &ue) {
				err = &userError{err: err}
			}
		}
		*f.value, f.base.err = v, err
	}
	if c.ex.sem != nil && c.scope != "" {
		// A worker that waits for nested work must never deadlock while
		// holding the last concurrency slot. Under a cap nested work is
		// deterministic and serialized into its declaring worker.
		run()
		return f
	}
	go func() {
		if c.ex.sem != nil {
			select {
			case c.ex.sem <- struct{}{}:
				defer func() { <-c.ex.sem }()
			case <-c.ctx.Done():
				f.base.err = systemf(c.ctx.Err())
				close(f.base.done)
				return
			}
		}
		run()
	}()
	return f
}
