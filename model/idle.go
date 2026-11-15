package model

import (
	"context"
	"io"
	"sync/atomic"
	"time"

	"github.com/threads3/framework/schema"
)

// DefaultStreamIdle is how long a provider may send nothing — before its
// response headers or between bytes of the stream — until the call is
// given up as provider_unavailable (retryable). Providers keep streams
// alive with pings and reasoning deltas; a connection silent this long is
// stuck, and without a limit the run would hang until someone cancels it.
// WithStreamIdle overrides it per call.
var DefaultStreamIdle = 10 * time.Minute

type streamIdleKey struct{}

// WithStreamIdle sets the idle limit of provider calls made with ctx
// (0 = DefaultStreamIdle, negative = no limit).
func WithStreamIdle(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, streamIdleKey{}, d)
}

// StreamIdle is the idle limit in effect for ctx (0 = none).
func StreamIdle(ctx context.Context) time.Duration {
	d, _ := ctx.Value(streamIdleKey{}).(time.Duration)
	if d == 0 {
		d = DefaultStreamIdle
	}
	return max(d, 0)
}

// idleGuard cancels a request once nothing arrived for d.
type idleGuard struct {
	d      time.Duration
	cancel context.CancelFunc
	last   atomic.Int64 // unix nanos of the last activity
	fired  atomic.Bool
	timer  *time.Timer
}

func newIdleGuard(d time.Duration, cancel context.CancelFunc) *idleGuard {
	g := &idleGuard{d: d, cancel: cancel}
	g.touch()
	g.timer = time.AfterFunc(d, g.check)
	return g
}

func (g *idleGuard) touch() { g.last.Store(time.Now().UnixNano()) }

// check fires when the last activity is d old, else waits for the rest.
func (g *idleGuard) check() {
	if rest := g.d - time.Since(time.Unix(0, g.last.Load())); rest > 0 {
		g.timer.Reset(rest)
		return
	}
	g.fired.Store(true)
	g.cancel()
}

// stop ends the guard and releases the request context.
func (g *idleGuard) stop() {
	g.timer.Stop()
	g.cancel()
}

func (g *idleGuard) err() error {
	return schema.Errorf(schema.CodeProviderUnavailable, "the model sent no data for %s; the call was given up", g.d)
}

// idleBody feeds the guard from the response body.
type idleBody struct {
	io.ReadCloser
	g *idleGuard
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.g.touch()
	}
	if err != nil && b.g.fired.Load() {
		return n, b.g.err()
	}
	return n, err
}

func (b *idleBody) Close() error {
	b.g.stop()
	return b.ReadCloser.Close()
}
