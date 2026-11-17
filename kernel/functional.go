package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
)

// Functional API (LangGraph's @entrypoint / @task): a workflow written as
// one Go function instead of a graph. The entrypoint runs as the single
// node of a checkpointed graph; each Task call inside it is journaled, so
// a re-run of the entrypoint — after an Interrupt, a crash or a retry —
// gets the results of the calls that already finished instead of running
// them again, and continues from the first unfinished one. The entrypoint
// must be deterministic between tasks: the same calls in the same order.

// Entrypoint is a durable workflow function on a thread.
type Entrypoint[In, Out any] struct {
	r      *Runnable
	input  Channel[In]
	output Channel[Out]
}

type fnCtxKey struct{}

// fnRun numbers the task calls of one entrypoint run (per task name), so
// a call keeps its journal key across re-runs.
type fnRun struct {
	mu       sync.Mutex
	calls    map[string]int
	previous json.RawMessage
}

// NewEntrypoint compiles fn as a durable workflow (name is the node name in
// the thread's history). The thread's previous return value is available
// to fn through Previous (short-term memory across invocations).
func NewEntrypoint[In, Out any](name string, fn func(ctx context.Context, in In) (Out, error), opts ...CompileOption) (*Entrypoint[In, Out], error) {
	e := &Entrypoint[In, Out]{input: NewChannel[In]("__fn_input"), output: NewChannel[Out]("__fn_output")}
	if name == "" {
		name = "entrypoint"
	}
	g := New(e.input, e.output).
		AddNode(name, func(ctx context.Context, s State) (*Command, error) {
			run := &fnRun{calls: map[string]int{}}
			if v, ok := s.values[e.output.name]; ok {
				run.previous = v.bytes()
			}
			out, err := fn(context.WithValue(ctx, fnCtxKey{}, run), e.input.Get(s))
			if err != nil {
				return nil, err
			}
			return Update(e.output.Set(out)), nil
		}).
		AddEdge(START, name)
	r, err := g.Compile(opts...)
	if err != nil {
		return nil, err
	}
	e.r = r
	return e, nil
}

// Invoke runs the entrypoint on cfg's thread with in. A pause (Interrupt
// inside fn or a task) returns the pending interrupts; answer them with
// Resume.
func (e *Entrypoint[In, Out]) Invoke(ctx context.Context, cfg Config, in In) (Out, []PendingInterrupt, error) {
	return e.run(ctx, cfg, Values(e.input.Set(in)))
}

// Resume answers the thread's pending interrupt with v and continues: fn
// runs again, finished tasks answer from the journal.
func (e *Entrypoint[In, Out]) Resume(ctx context.Context, cfg Config, v any) (Out, []PendingInterrupt, error) {
	return e.run(ctx, cfg, Resume(v))
}

// Continue resumes an invocation that stopped without finishing (a crash,
// a cancelled context): finished tasks are not run again.
func (e *Entrypoint[In, Out]) Continue(ctx context.Context, cfg Config) (Out, []PendingInterrupt, error) {
	return e.run(ctx, cfg, nil)
}

func (e *Entrypoint[In, Out]) run(ctx context.Context, cfg Config, in *Input) (Out, []PendingInterrupt, error) {
	var zero Out
	res, err := e.r.Invoke(ctx, cfg, in)
	if err != nil {
		return zero, nil, err
	}
	if res.Interrupted() {
		return zero, res.Interrupts, nil
	}
	return e.output.Get(res.State), nil, nil
}

// Runnable is the compiled graph behind the entrypoint: GetState, History,
// UpdateState and time travel work as for any graph.
func (e *Entrypoint[In, Out]) Runnable() *Runnable { return e.r }

// Previous returns the value the entrypoint returned on this thread last
// time (LangGraph's `previous`); false on the thread's first run or
// outside an entrypoint.
func Previous[T any](ctx context.Context) (T, bool) {
	var v T
	run, ok := ctx.Value(fnCtxKey{}).(*fnRun)
	if !ok || run.previous == nil {
		return v, false
	}
	if err := json.Unmarshal(run.previous, &v); err != nil {
		return v, false
	}
	return v, true
}

// Task is a durable step of an entrypoint: its result is recorded the
// moment it returns, and a re-run of the entrypoint gets the recorded
// result instead of calling fn again. Results must be JSON-encodable.
// Outside an entrypoint a Task is a plain function call.
type Task[In, Out any] struct {
	name string
	fn   func(ctx context.Context, in In) (Out, error)
}

// NewTask declares a task; name keys its journal entries (unique per
// entrypoint).
func NewTask[In, Out any](name string, fn func(ctx context.Context, in In) (Out, error)) *Task[In, Out] {
	return &Task[In, Out]{name: name, fn: fn}
}

// Call runs the task (or returns its recorded result).
func (t *Task[In, Out]) Call(ctx context.Context, in In) (Out, error) {
	return t.call(ctx, t.key(ctx), in)
}

// Go starts the task concurrently (LangGraph's future); Wait returns its
// result. The call's position is taken when Go is called, so parallel
// calls keep stable keys as long as fn starts them in the same order.
// A task that pauses concurrently with others should use InterruptFor
// (answers matched by key, not by order).
func (t *Task[In, Out]) Go(ctx context.Context, in In) *Future[Out] {
	f := &Future[Out]{done: make(chan struct{})}
	key := t.key(ctx)
	go func() {
		defer close(f.done)
		f.v, f.err = t.call(ctx, key, in)
	}()
	return f
}

func (t *Task[In, Out]) key(ctx context.Context) string {
	run, ok := ctx.Value(fnCtxKey{}).(*fnRun)
	if !ok {
		return ""
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	n := run.calls[t.name]
	run.calls[t.name] = n + 1
	return "task:" + t.name + "#" + strconv.Itoa(n)
}

func (t *Task[In, Out]) call(ctx context.Context, key string, in In) (Out, error) {
	var out Out
	if key == "" {
		return t.fn(ctx, in)
	}
	raw, err := Journal(ctx, key, func() (json.RawMessage, error) {
		v, err := t.fn(ctx, in)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	})
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("kernel: task %s: recorded result: %w", t.name, err)
	}
	return out, nil
}

// Future is a task started with Go.
type Future[T any] struct {
	done chan struct{}
	v    T
	err  error
}

// Wait blocks until the task finished and returns its result.
func (f *Future[T]) Wait() (T, error) {
	<-f.done
	return f.v, f.err
}
