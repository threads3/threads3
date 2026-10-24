package model

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/threads3/framework/schema"
)

// sleepSpy records requested delays without sleeping.
type sleepSpy struct {
	delays []time.Duration
	fail   error
}

func (s *sleepSpy) sleep(_ context.Context, d time.Duration) error {
	s.delays = append(s.delays, d)
	return s.fail
}

func TestRetrySuccessFirstTry(t *testing.T) {
	spy := &sleepSpy{}
	calls := 0
	err := Retry(context.Background(),
		RetryConfig{Sleep: spy.sleep},
		func(context.Context) error { calls++; return nil })
	if err != nil || calls != 1 || len(spy.delays) != 0 {
		t.Fatalf("err=%v calls=%d delays=%v", err, calls, spy.delays)
	}
}

func TestRetryRetriesRetryable(t *testing.T) {
	spy := &sleepSpy{}
	calls := 0
	err := Retry(context.Background(),
		RetryConfig{Sleep: spy.sleep, BaseDelay: time.Second, MaxDelay: time.Minute},
		func(context.Context) error {
			calls++
			if calls < 3 {
				return schema.Errorf(schema.CodeProviderUnavailable, "down")
			}
			return nil
		})
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if calls != 3 {
		t.Fatalf("calls = %d", calls)
	}
	if len(spy.delays) != 2 {
		t.Fatalf("delays = %v", spy.delays)
	}
	// Equal jitter: uniform in [d/2, d).
	for i, d := range spy.delays {
		base := time.Second << i
		if d < base/2 || d >= base {
			t.Fatalf("delay %d = %v out of [%v,%v)", i, d, base/2, base)
		}
	}
}

func TestRetryStopsOnNonRetryable(t *testing.T) {
	spy := &sleepSpy{}
	calls := 0
	want := schema.Errorf(schema.CodePolicyDenied, "nope")
	err := Retry(context.Background(),
		RetryConfig{Sleep: spy.sleep},
		func(context.Context) error { calls++; return want })
	if !errors.Is(err, want) || calls != 1 || len(spy.delays) != 0 {
		t.Fatalf("err=%v calls=%d delays=%v", err, calls, spy.delays)
	}
}

func TestRetryHonorsRetryAfter(t *testing.T) {
	spy := &sleepSpy{}
	err := Retry(context.Background(),
		RetryConfig{Sleep: spy.sleep},
		func(context.Context) error {
			e := schema.Errorf(schema.CodeRateLimited, "rl")
			e.Details = map[string]any{"retry_after": 7 * time.Second}
			return e
		})
	if schema.CodeOf(err) != schema.CodeRateLimited {
		t.Fatalf("err = %v", err)
	}
	for i, d := range spy.delays {
		if d != 7*time.Second {
			t.Fatalf("delay %d = %v, want 7s", i, d)
		}
	}
	if len(spy.delays) != 2 {
		t.Fatalf("delays = %v", spy.delays)
	}
}

func TestRetryMaxAttempts(t *testing.T) {
	spy := &sleepSpy{}
	calls := 0
	err := Retry(context.Background(),
		RetryConfig{Sleep: spy.sleep, MaxAttempts: 5},
		func(context.Context) error {
			calls++
			return schema.Errorf(schema.CodeProviderUnavailable, "down")
		})
	if calls != 5 || err == nil || len(spy.delays) != 4 {
		t.Fatalf("err=%v calls=%d delays=%v", err, calls, spy.delays)
	}
}

func TestRetryContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := Retry(ctx,
		RetryConfig{Sleep: (&sleepSpy{}).sleep},
		func(context.Context) error {
			calls++
			return schema.Errorf(schema.CodeProviderUnavailable, "down")
		})
	if calls != 0 {
		t.Fatalf("calls = %d", calls)
	}
	if schema.CodeOf(err) != schema.CodeCancelled {
		t.Fatalf("err = %v", err)
	}
}

func TestRetryCancelDuringSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := Retry(ctx,
		RetryConfig{Sleep: func(context.Context, time.Duration) error {
			cancel()
			return ctx.Err()
		}},
		func(context.Context) error {
			calls++
			return schema.Errorf(schema.CodeProviderUnavailable, "down")
		})
	if calls != 1 {
		t.Fatalf("calls = %d", calls)
	}
	if schema.CodeOf(err) != schema.CodeCancelled {
		t.Fatalf("err = %v", err)
	}
}

func TestRetryDefaultsApplied(t *testing.T) {
	calls := 0
	err := Retry(context.Background(), RetryConfig{},
		func(context.Context) error {
			calls++
			return schema.Errorf(schema.CodeProviderUnavailable, "down")
		})
	if calls != 3 || err == nil {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
