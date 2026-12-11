// Package durable runs deterministic Go functions as durable executions
// on the append-only thread log: finished steps replay from the log,
// waits pause the thread for external answers, non-idempotent effects stop
// for reconciliation when their outcome is unknown, and concurrent work is
// keyed when it is declared so recovery can re-run the same function
// without repeating finished work.
//
// The workflow function must be deterministic between durable operations:
// no wall-clock time, randomness or outside I/O there. Use Now, Rand or
// Step for those values. Generated operation names must not contain slash
// or number sign. Results and answers are JSON encoded; errors come
// back from a replay as *Error with their original type name and message.
package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/threads3/threads3/log"
)

// Errors reported by durable execution (test with errors.Is).
var (
	// ErrNondeterministic means the function's durable operations no
	// longer match the operations recorded on the thread.
	ErrNondeterministic = errors.New("durable: nondeterministic execution")
	// ErrThreadBusy means another writer currently owns the thread.
	ErrThreadBusy = errors.New("durable: thread busy")
)

// Status is the state Run returns.
type Status string

const (
	StatusDone           Status = "done"
	StatusPaused         Status = "paused"
	StatusOutcomeUnknown Status = "outcome_unknown"
)

// Result is the outcome of one Run invocation. Out is meaningful when
// Status is StatusDone. Pending describes the waits or unknown effects
// that stopped execution otherwise.
type Result[Out any] struct {
	Thread  string    `json:"thread"`
	Status  Status    `json:"status"`
	Out     Out       `json:"out,omitempty"`
	Pending []Pending `json:"pending,omitempty"`
}

// Pending is one durable wait. Key is the await, effect or child key;
// Prompt and Effect are the JSON values presented to the person or system
// answering it. Child names a child thread when execution waits there;
// Children carries that child thread's own pending operations.
type Pending struct {
	Key     string          `json:"key"`
	Prompt  json.RawMessage `json:"prompt,omitempty"`
	Unknown bool            `json:"unknown,omitempty"`
	Effect  json.RawMessage `json:"effect,omitempty"`
	// EffectID identifies the exact started-effect entry whose outcome is
	// unknown. Clients can echo it in Verdict.EffectID so a delayed verdict
	// cannot be applied to a newer rerun of the same effect key.
	EffectID string    `json:"effect_id,omitempty"`
	Child    string    `json:"child,omitempty"`
	Children []Pending `json:"children,omitempty"`
}

// Error is the serialized form of an error recorded in the log. Type is
// the original Go error type string when it was not already an *Error;
// Data is preserved when the recorded error carried structured details.
type Error struct {
	Type    string          `json:"type"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *Error) Error() string {
	if e == nil || e.Type == "" {
		if e == nil {
			return ""
		}
		return e.Message
	}
	return e.Type + ": " + e.Message
}

// PanicError is a panic recovered from the workflow function or one of
// its goroutines.
type PanicError struct {
	Value any
}

func (e *PanicError) Error() string { return fmt.Sprintf("durable: panic: %v", e.Value) }

// Durability selects when appended records must reach the store's
// durability barrier.
type Durability string

const (
	// DurabilitySync (the default) flushes every record batch before the
	// durable operation returns.
	DurabilitySync Durability = "sync"
	// DurabilityAsync flushes in the background in append order. The first
	// flush error fails later appends and the Run.
	DurabilityAsync Durability = "async"
	// DurabilityExit flushes when the Run ends. Effect start records still
	// flush before the effect runs.
	DurabilityExit Durability = "exit"
)

// Multitask selects what happens when another writer owns the thread.
type Multitask int

const (
	// MultitaskReject (the default) returns ErrThreadBusy.
	MultitaskReject Multitask = iota
	// MultitaskEnqueue waits for write ownership until ctx is cancelled.
	MultitaskEnqueue Multitask = 1
)

type runConfig struct {
	durability     Durability
	multitask      Multitask
	maxConcurrency int
	snapshotEvery  int64
	callbacks      []Handler
}

// RunOption configures one Run. Options are constructed by the With*
// functions; the zero value is ignored.
type RunOption struct{ apply func(*runConfig) }

// WithDurability sets when records become durable. The default is
// DurabilitySync.
func WithDurability(d Durability) RunOption {
	return RunOption{apply: func(c *runConfig) { c.durability = d }}
}

// WithMultitask sets whether concurrent invocations reject or wait for
// the thread's write ownership.
func WithMultitask(m Multitask) RunOption {
	return RunOption{apply: func(c *runConfig) { c.multitask = m }}
}

// WithMaxConcurrency caps the goroutines started by Go. Under a cap,
// nested Go calls are serialized into their declaring worker so a worker
// waiting for child work cannot deadlock on its own slot. n <= 0 means no
// explicit limit.
func WithMaxConcurrency(n int) RunOption {
	return RunOption{apply: func(c *runConfig) { c.maxConcurrency = n }}
}

// WithSnapshotEvery sets how many durable commits trigger a recovery
// snapshot (default 16). Values below 1 disable snapshots.
func WithSnapshotEvery(n int64) RunOption {
	return RunOption{apply: func(c *runConfig) { c.snapshotEvery = n }}
}

func defaultRunConfig() runConfig {
	return runConfig{durability: DurabilitySync, multitask: MultitaskReject, snapshotEvery: 16}
}

type userError struct{ err error }

func (e *userError) Error() string { return e.err.Error() }
func (e *userError) Unwrap() error { return e.err }

// Run executes fn on thread. A new thread is created when absent (an
// empty thread id is generated); an existing thread is replayed from its
// log and continued. A wait returns a paused Result rather than an error;
// answer it with Resume or Reconcile and call Run again.
func Run[Out any](ctx context.Context, st log.Store, thread string, fn func(Ctx) (Out, error), opts ...RunOption) (res Result[Out], err error) {
	if err := ctx.Err(); err != nil {
		return res, systemf(err)
	}
	if fn == nil {
		return res, systemf(errors.New("durable: nil workflow"))
	}
	cfg := defaultRunConfig()
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	if cfg.durability != DurabilitySync && cfg.durability != DurabilityAsync && cfg.durability != DurabilityExit {
		return res, systemf(fmt.Errorf("durable: durability %q", cfg.durability))
	}
	h, err := openForRun(ctx, st, thread, cfg.multitask)
	if err != nil {
		return res, systemf(err)
	}
	defer func() {
		if cerr := h.Close(); err == nil && cerr != nil {
			err = systemf(cerr)
		}
	}()
	thread = h.Header().ID
	res.Thread = thread

	all, err := log.All(ctx, h)
	if err != nil {
		return res, systemf(err)
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return res, systemf(err)
	}
	hist, delta, err := loadHistory(path)
	if err != nil {
		return res, systemf(err)
	}
	ex := newExecution(ctx, st, h, hist, cfg)
	ex.delta = delta
	defer func() {
		if ferr := ex.finish(); err == nil && ferr != nil {
			err = systemf(ferr)
		}
	}()

	ctx = withCallbackConfig(ctx, cfg, thread)
	ex.ctx = ctx
	out, pauses, runErr := execute(ctx, ex, fn)
	if len(pauses) != 0 && runErr == nil {
		res.Status = StatusPaused
		res.Pending = make([]Pending, 0, len(pauses))
		unknown := false
		seen := map[string]bool{}
		for _, p := range pauses {
			if !seen[p.pending.Key] {
				seen[p.pending.Key] = true
				res.Pending = append(res.Pending, p.pending)
			}
			unknown = unknown || p.pending.Unknown
		}
		if unknown {
			res.Status = StatusOutcomeUnknown
		}
		return res, nil
	}
	if runErr != nil {
		return res, runErr
	}
	res.Status, res.Out = StatusDone, out
	return res, nil
}

func openForRun(ctx context.Context, st log.Store, thread string, mode Multitask) (log.Handle, error) {
	for {
		var h log.Handle
		var err error
		if thread == "" {
			h, err = st.Create(ctx, log.Header{})
		} else {
			h, err = st.Open(ctx, thread, log.ReadWrite)
			if errors.Is(err, log.ErrNotFound) {
				h, err = st.Create(ctx, log.Header{ID: thread})
				if errors.Is(err, log.ErrExists) {
					continue
				}
			}
		}
		switch {
		case err == nil:
			return h, nil
		case errors.Is(err, log.ErrAlreadyOwned) && mode == MultitaskEnqueue:
			t := time.NewTimer(25 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			case <-t.C:
			}
		case errors.Is(err, log.ErrAlreadyOwned):
			return nil, fmt.Errorf("%w: %v", ErrThreadBusy, err)
		default:
			return nil, err
		}
	}
}
