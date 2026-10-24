package model

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/threads3/framework/schema"
)

// RetryConfig tunes Retry.
type RetryConfig struct {
	MaxAttempts int           // total attempts; defaults to 3
	BaseDelay   time.Duration // first backoff delay; defaults to 500ms
	MaxDelay    time.Duration // backoff cap; defaults to 30s
	// Sleep waits between attempts. Nil installs a context-aware timer.
	// Tests inject a fake to observe delays.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Retry calls fn until it succeeds, returns a non-retryable error, or
// MaxAttempts is exhausted. Between attempts it waits with exponential
// backoff plus jitter; a schema.Error carrying a time.Duration in
// Details["retry_after"] overrides the computed delay for that attempt.
func Retry(ctx context.Context, cfg RetryConfig, fn func(ctx context.Context) error) error {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = 500 * time.Millisecond
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = 30 * time.Second
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = defaultSleep
	}

	var err error
	for attempt := 0; attempt < cfg.MaxAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return schema.Wrap(ctxErr, schema.CodeCancelled, "context done")
		}
		err = fn(ctx)
		if err == nil || !schema.IsRetryable(err) || attempt == cfg.MaxAttempts-1 {
			return err
		}
		if serr := sleep(ctx, retryDelay(cfg, attempt, err)); serr != nil {
			return schema.Wrap(serr, schema.CodeCancelled, "context done")
		}
	}
	return err
}

// retryDelay computes the wait before the next attempt: exponential backoff
// (BaseDelay << attempt) capped at MaxDelay with +-50% jitter, unless the
// error carries a provider-supplied retry_after.
func retryDelay(cfg RetryConfig, attempt int, err error) time.Duration {
	var se *schema.Error
	if errors.As(err, &se) && se.Details != nil {
		if ra, ok := se.Details["retry_after"].(time.Duration); ok && ra > 0 {
			return ra
		}
	}
	d := cfg.BaseDelay << attempt
	if d > cfg.MaxDelay {
		d = cfg.MaxDelay
	}
	// Equal jitter: uniform in [d/2, d).
	half := d / 2
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
