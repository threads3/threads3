// Package script runs middleware written in JavaScript
// (agent-design-v0.3/25-plugin-packages.md §4): a script is the transport
// of a remote.Middleware — it receives the middleware/v1 request envelope
// and returns the response envelope — so the protocol's data scopes,
// strict decoding, permissions, fail modes, recording and conformance
// checks apply unchanged.
//
// A script defines `function handle(req)` (may be async) returning {} (no
// change), {decision, note} or a full envelope; the protocol field is
// filled in when missing. It runs in QuickJS compiled to WebAssembly with
// no network, no tools, no host functions, an empty scratch directory, a
// capped heap and the middleware's timeout.
package script

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/threads3/threads3/govern/remote"
	"github.com/threads3/threads3/i18n"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/jsrt"
)

// Limits of a script.
const (
	MaxSource       = 64 << 10
	DefaultMemoryMB = 32
	maxConsole      = 1000
)

// Options bound a script's evaluations.
type Options struct {
	// MemoryMB caps the heap (default 32).
	MemoryMB int
	// Limiter bounds concurrent evaluations across scripts (nil = none).
	Limiter *Limiter
}

// Limiter bounds how many evaluations run at once; callers beyond the
// limit wait until a slot frees or their context ends.
type Limiter struct{ slots chan struct{} }

// NewLimiter returns a limiter of n slots (at least 1).
func NewLimiter(n int) *Limiter { return &Limiter{slots: make(chan struct{}, max(n, 1))} }

func (l *Limiter) acquire(ctx context.Context) error {
	if l == nil {
		return nil
	}
	select {
	case l.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return i18n.Errorf("too many scripts running: %w", ctx.Err())
	}
}

func (l *Limiter) release() {
	if l != nil {
		<-l.slots
	}
}

var warm sync.Once

// Warm compiles the interpreter once per process (the first evaluation
// takes a few hundred milliseconds, more than a short middleware timeout
// allows). Hosts call it at startup; Caller starts it in the background.
func Warm() {
	warm.Do(func() {
		_, _ = jsrt.Run(context.Background(), jsrt.Config{MemoryMB: DefaultMemoryMB, Timeout: time.Minute, MaxWall: time.Minute}, "return 1")
	})
}

// Check reports whether source fits the limits, compiles and defines
// function handle (it runs the script's top level, not handle).
func Check(ctx context.Context, source string, o Options) error {
	if err := sized(source); err != nil {
		return err
	}
	Warm()
	ctx, cancel := context.WithTimeout(ctx, remote.MaxTimeout)
	defer cancel()
	res, err := eval(ctx, o, source+"\n;return typeof handle;", nil)
	if err != nil {
		return err
	}
	if res.Value != `"function"` {
		return i18n.Errorf("the script must define function handle(req)")
	}
	return nil
}

// Caller returns the transport evaluating source once per request; the
// evaluation is bounded by the request context (the middleware's
// timeout).
func Caller(source string, o Options) remote.Caller {
	go Warm()
	return func(ctx context.Context, req *remote.Request) ([]byte, error) {
		if err := sized(source); err != nil {
			return nil, err
		}
		state, err := json.Marshal(req)
		if err != nil {
			return nil, err
		}
		res, err := eval(ctx, o, source+"\n;if (typeof handle !== 'function') throw new Error('handle is not defined');\nreturn (await handle(state)) ?? {};", state)
		if err != nil {
			return nil, err
		}
		return envelope(res.Value)
	}
}

func sized(source string) error {
	if len(source) > MaxSource {
		return i18n.Errorf("the script is larger than 64 KiB")
	}
	return nil
}

func eval(ctx context.Context, o Options, code string, state json.RawMessage) (jsrt.Result, error) {
	if err := o.Limiter.acquire(ctx); err != nil {
		return jsrt.Result{}, err
	}
	defer o.Limiter.release()
	budget := remote.DefaultTimeout
	if dl, ok := ctx.Deadline(); ok {
		budget = time.Until(dl)
	}
	if budget <= 0 {
		return jsrt.Result{}, i18n.Errorf("script stopped: time or memory limit exceeded")
	}
	mem := o.MemoryMB
	if mem <= 0 {
		mem = DefaultMemoryMB
	}
	res, err := jsrt.Run(ctx, jsrt.Config{MemoryMB: mem, Timeout: budget, MaxWall: budget, MaxScratch: 1 << 20,
		MaxOut: remote.MaxResponse + 1, State: state}, code)
	switch {
	case errors.Is(err, jsrt.ErrLimit):
		return res, i18n.Errorf("script stopped: time or memory limit exceeded")
	case err != nil:
		if c := clip.Runes(res.Console, maxConsole); c != "" {
			return res, i18n.Errorf("script %v (console: %s)", err, c)
		}
		return res, i18n.Errorf("script %v", err)
	}
	return res, nil
}

// envelope turns handle's return value into a protocol response body: an
// object, with the protocol filled in when the script left it out.
func envelope(value string) ([]byte, error) {
	if len(value) > remote.MaxResponse {
		return nil, i18n.Errorf("the response is larger than 64 KiB")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value), &obj); err != nil || obj == nil {
		return nil, i18n.Errorf("handle must return an object (got %s)", clip.Runes(value, 200))
	}
	if _, ok := obj["protocol"]; !ok {
		obj["protocol"] = json.RawMessage(`"` + remote.Protocol + `"`)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(obj); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(buf.Bytes()), nil
}
