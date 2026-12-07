package durable

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/threads3/threads3/log"
)

var errOutsideRun = errors.New("durable: operation outside Run")
var errStepPaused = errors.New("durable: step paused")

// RetryPolicy retries a failing step before its final error is recorded.
type RetryPolicy struct {
	// MaxAttempts counts the first try; < 2 disables retries.
	MaxAttempts int
	// InitialInterval before the second attempt (default 500 ms), times
	// BackoffFactor (default 2) per attempt, capped at MaxInterval
	// (default 30 s).
	InitialInterval time.Duration
	BackoffFactor   float64
	MaxInterval     time.Duration
	// RetryOn picks retryable errors (nil = every error).
	RetryOn func(error) bool
}

// FromContext returns the durable context carried by a Step function's
// context. It preserves the step's operation scope even when timeout or
// other standard context wrappers hide the concrete Ctx type.
func FromContext(ctx context.Context) (Ctx, bool) {
	if ctx == nil {
		return Ctx{}, false
	}
	if c, ok := ctx.(Ctx); ok {
		return c, true
	}
	c, ok := ctx.Value(durableContextKey{}).(Ctx)
	if !ok {
		return Ctx{}, false
	}
	c.ctx = ctx
	return c, true
}

type stepConfig struct {
	retry    RetryPolicy
	timeout  time.Duration
	cacheTTL time.Duration
	cacheKey string
	cache    bool
	prepare  func(context.Context) error
}

// StepOption configures one Step. Options are constructed by Retry,
// Timeout, Cache and StepPrepare; the zero value is ignored.
type StepOption struct{ apply func(*stepConfig) }

// Retry sets a step's retry policy.
func Retry(p RetryPolicy) StepOption {
	return StepOption{apply: func(c *stepConfig) { c.retry = p }}
}

// Timeout bounds every individual attempt of a step.
func Timeout(d time.Duration) StepOption {
	return StepOption{apply: func(c *stepConfig) { c.timeout = d }}
}

// Cache stores successful step results in this process for ttl under key
// (empty = the step's durable key). Keys are global, so callers must
// namespace them. A hit is still written to the thread log before use, so
// recovery does not depend on the cache.
func Cache(ttl time.Duration, key string) StepOption {
	return StepOption{apply: func(c *stepConfig) { c.cache, c.cacheTTL, c.cacheKey = true, ttl, key }}
}

// StepPrepare runs preparation only when the step has no recorded or cached
// outcome. Preparation errors are returned directly and are never memoized,
// making it suitable for fresh-execution infrastructure setup.
func StepPrepare(fn func(context.Context) error) StepOption {
	return StepOption{apply: func(c *stepConfig) { c.prepare = fn }}
}

type cachedOutcome struct {
	Result  json.RawMessage
	Expires time.Time
}

var stepCache sync.Map // key → cachedOutcome

// Step runs fn once and records its JSON result or error. A replay
// answers from the recorded step entry instead of calling fn again.
func Step[T any](c Ctx, name string, fn func(context.Context) (T, error), opts ...StepOption) (T, error) {
	if fn == nil {
		var zero T
		return zero, systemf(errors.New("durable: nil step"))
	}
	return stepEntries(c, name, func(ctx context.Context) (T, []log.Entry, error) {
		v, err := fn(ctx)
		return v, nil, err
	}, false, opts...)
}

// StepEntries is Step with additional log entries committed in the same
// all-or-nothing batch as the step record (entries first, then the record).
// The entries are discarded when fn returns an error. Cache is incompatible
// with StepEntries because a process-local hit cannot reconstruct them.
func StepEntries[T any](c Ctx, name string, fn func(context.Context) (T, []log.Entry, error), opts ...StepOption) (T, error) {
	if fn == nil {
		var zero T
		return zero, systemf(errors.New("durable: nil step"))
	}
	return stepEntries(c, name, fn, true, opts...)
}

func stepEntries[T any](c Ctx, name string, fn func(context.Context) (T, []log.Entry, error), withEntries bool, opts ...StepOption) (T, error) {
	var zero T
	if !c.valid() {
		return zero, systemf(errOutsideRun)
	}
	if err := c.Err(); err != nil {
		return zero, systemf(err)
	}
	key, err := c.key(name)
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.encounter(key, "step"); err != nil {
		return zero, err
	}
	if rec, ok := c.ex.stepData(key); ok {
		return decodeOutcome[T](key, rec.Result, rec.Error)
	}
	cfg := stepConfig{}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	cacheKey := cfg.cacheKey
	if cacheKey == "" {
		cacheKey = key
	}
	if cfg.cache {
		if withEntries {
			return zero, systemf(errors.New("durable: cache is incompatible with StepEntries"))
		}
		if v, ok := stepCache.Load(cacheKey); ok {
			cp := v.(cachedOutcome)
			if cp.Expires.IsZero() || time.Now().Before(cp.Expires) {
				if err := appendStep(c, key, cp.Result, nil); err != nil {
					return zero, err
				}
				return decodeOutcome[T](key, cp.Result, nil)
			}
			stepCache.Delete(cacheKey)
		}
	}
	if cfg.prepare != nil {
		if err := cfg.prepare(c); err != nil {
			return zero, err
		}
	}
	if err := c.Err(); err != nil {
		return zero, systemf(err)
	}
	v, entries, err := runStepAttempts(c, key, fn, cfg)
	if err != nil && cancelledByParent(c, err) {
		return zero, systemf(err)
	}
	if err != nil && isSystemError(err) {
		return v, err
	}
	if err == nil || !cancelledByParent(c, err) {
		var raw json.RawMessage
		if err == nil {
			var merr error
			raw, merr = marshalResult(v)
			if merr != nil {
				return zero, systemf(fmt.Errorf("durable: step %q result: %w", key, merr))
			}
		} else {
			entries = nil
		}
		if aerr := appendStepEntries(c, key, raw, encodeError(err), entries); aerr != nil {
			return zero, aerr
		}
		if err == nil && cfg.cache {
			expires := time.Time{}
			if cfg.cacheTTL > 0 {
				expires = time.Now().Add(cfg.cacheTTL)
			}
			stepCache.Store(cacheKey, cachedOutcome{Result: raw, Expires: expires})
		}
	}
	return v, err
}

func runStepAttempts[T any](c Ctx, key string, fn func(context.Context) (T, []log.Entry, error), cfg stepConfig) (T, []log.Entry, error) {
	var zero T
	attempts := cfg.retry.MaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	delay := cfg.retry.InitialInterval
	if delay <= 0 {
		delay = 500 * time.Millisecond
	}
	factor := cfg.retry.BackoffFactor
	if factor <= 0 {
		factor = 2
	}
	maxDelay := cfg.retry.MaxInterval
	if maxDelay <= 0 {
		maxDelay = 30 * time.Second
	}
	for attempt := 1; ; attempt++ {
		futureStart := c.ex.futureCount()
		counts := c.ex.countSnapshot(key)
		scoped := Ctx{ctx: c.ctx, ex: c.ex, scope: key}
		var ctx context.Context = scoped
		cancel := context.CancelFunc(nil)
		if cfg.timeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, cfg.timeout)
		}
		stepCtx, stepInfo := CallbackStart(ctx, KindStep, key, key, nil, map[string]any{"attempt": attempt})
		if _, ok := stepCtx.(Ctx); !ok {
			stepCtx = Ctx{ctx: stepCtx, ex: c.ex, scope: key}
		}
		var v T
		var entries []log.Entry
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					perr := stepPanicError(p)
					CallbackError(stepCtx, stepInfo, perr)
					panic(p)
				}
			}()
			v, entries, err = fn(stepCtx)
		}()
		if err != nil {
			CallbackError(stepCtx, stepInfo, err)
		} else {
			CallbackEnd(stepCtx, stepInfo, v)
		}
		if cancel != nil {
			cancel()
		}
		if err == nil || attempt >= attempts || (cfg.retry.RetryOn != nil && !cfg.retry.RetryOn(err)) || c.Err() != nil {
			return v, entries, err
		}
		c.ex.quiesceScope(key, futureStart)
		c.ex.restoreCounts(key, counts)
		t := time.NewTimer(delay)
		select {
		case <-c.Done():
			t.Stop()
			return zero, nil, systemf(c.Err())
		case <-t.C:
		}
		delay = time.Duration(float64(delay) * factor)
		if delay > maxDelay {
			delay = maxDelay
		}
	}
}

func stepPanicError(p any) error {
	if _, ok := p.(pauseSignal); ok {
		return errStepPaused
	}
	if err, ok := p.(error); ok {
		return err
	}
	return &PanicError{Value: p}
}

func cancelledByParent(c Ctx, err error) bool {
	return c.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
}

func appendStep(c Ctx, key string, raw json.RawMessage, ed *log.ErrorData) error {
	return appendStepEntries(c, key, raw, ed, nil)
}

func appendStepEntries(c Ctx, key string, raw json.RawMessage, ed *log.ErrorData, entries []log.Entry) error {
	e, err := log.Step.New(log.StepData{Key: key, Result: raw, Error: ed})
	if err != nil {
		return systemf(err)
	}
	return c.ex.appendRecordBatch(context.WithoutCancel(c), e, entries, false)
}

func marshalResult[T any](v T) (json.RawMessage, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, errors.New("empty JSON encoding")
	}
	return raw, nil
}

func decodeOutcome[T any](key string, raw json.RawMessage, ed *log.ErrorData) (T, error) {
	var v T
	if ed != nil {
		return v, &Error{Type: ed.Type, Message: ed.Message, Data: ed.Data}
	}
	if len(raw) == 0 {
		return v, systemf(fmt.Errorf("durable: step %q has no recorded result", key))
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, systemf(fmt.Errorf("durable: step %q recorded result: %w", key, err))
	}
	return v, nil
}

func encodeError(err error) *log.ErrorData {
	if err == nil {
		return nil
	}
	var de *Error
	if errors.As(err, &de) {
		return &log.ErrorData{Type: de.Type, Message: de.Message, Data: de.Data}
	}
	t := reflect.TypeOf(err)
	name := "error"
	if t != nil {
		name = t.String()
	}
	return &log.ErrorData{Type: name, Message: err.Error()}
}

// Now returns a wall-clock time once and records it like a Step, making
// the time deterministic across replay.
func Now(c Ctx) (time.Time, error) {
	return Step(c, "durable.now", func(context.Context) (time.Time, error) {
		return time.Now().UTC(), nil
	})
}

// Rand returns a random uint64 once and records it like a Step. Use the
// returned value (for example as a seed) rather than reading randomness
// directly inside deterministic workflow code.
func Rand(c Ctx) (uint64, error) {
	return Step(c, "durable.rand", func(context.Context) (uint64, error) {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint64(b[:]), nil
	})
}
