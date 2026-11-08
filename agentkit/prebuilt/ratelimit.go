package prebuilt

import (
	"context"
	"sync"
	"time"

	"github.com/threads3/framework/agentkit"
)

// RateLimiter is a token bucket shared by every agent that uses it (one
// per provider account): Rate requests per second, bursts up to Burst.
type RateLimiter struct {
	Rate  float64
	Burst int

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// Wait blocks until a request may go out (or ctx ends).
func (l *RateLimiter) Wait(ctx context.Context) error {
	for {
		d := l.reserve()
		if d <= 0 {
			return nil
		}
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// reserve takes a token, or returns how long until one is available.
func (l *RateLimiter) reserve() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	burst := float64(max(l.Burst, 1))
	now := time.Now()
	if l.last.IsZero() {
		l.tokens, l.last = burst, now
	}
	l.tokens = min(burst, l.tokens+now.Sub(l.last).Seconds()*l.Rate)
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return 0
	}
	if l.Rate <= 0 {
		return time.Second
	}
	return time.Duration((1 - l.tokens) / l.Rate * float64(time.Second))
}

// ModelRateLimit waits for the limiter before every model call (Deep
// Agents' rate limiting: InMemoryRateLimiter on the chat model). Share
// one limiter between agents that use the same account.
func ModelRateLimit(l *RateLimiter) agentkit.Middleware {
	return agentkit.WrapModelCall("model_rate_limit", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if err := l.Wait(ctx); err != nil {
			return nil, err
		}
		return next(ctx, r)
	})
}
