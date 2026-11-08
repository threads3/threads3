package prebuilt_test

import (
	"context"
	"testing"
	"time"

	"github.com/threads3/framework/agentkit/prebuilt"
)

func TestRateLimiterSpacesRequests(t *testing.T) {
	l := &prebuilt.RateLimiter{Rate: 20, Burst: 1}
	start := time.Now()
	for i := 0; i < 4; i++ {
		if err := l.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	// burst 1 at 20/s: 3 waits of ~50ms
	if d := time.Since(start); d < 120*time.Millisecond {
		t.Fatalf("4 requests in %v", d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (&prebuilt.RateLimiter{Rate: 0.001, Burst: 1}).Wait(ctx); err != nil {
		t.Fatal("first token is free")
	}
	lim := &prebuilt.RateLimiter{Rate: 0.001, Burst: 1}
	_ = lim.Wait(context.Background())
	if lim.Wait(ctx) == nil {
		t.Fatal("a cancelled wait must fail")
	}
}
