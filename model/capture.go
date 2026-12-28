package model

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

// CaptureLimit bounds the bytes kept per request body and per response
// body of one attempt.
const CaptureLimit = 2 << 20

// Attempt is one HTTP exchange with a provider, as sent and as received.
// Credentials never appear: only the method, the URL without its query
// string and the bodies are kept.
type Attempt struct {
	Method            string    `json:"method"`
	URL               string    `json:"url"`
	StartedAt         time.Time `json:"started_at"`
	DurationMS        int64     `json:"duration_ms"`
	Request           string    `json:"request"`
	RequestBytes      int       `json:"request_bytes"`
	RequestTruncated  bool      `json:"request_truncated,omitempty"`
	Status            int       `json:"status,omitempty"`
	Response          string    `json:"response"`
	ResponseBytes     int       `json:"response_bytes"`
	ResponseTruncated bool      `json:"response_truncated,omitempty"`
	Error             string    `json:"error,omitempty"`
	// StreamChunks / StreamDropped: the stored Response is the complete
	// response assembled from a stream of this many events (the raw stream,
	// ResponseBytes long, was not kept — see modelio.Store.KeepRawStream).
	StreamChunks  int  `json:"stream_chunks,omitempty"`
	StreamDropped bool `json:"stream_dropped,omitempty"`
}

// Capture collects the raw provider exchanges of one model call
// (retries included). Install it with WithCapture; adapters report
// through CaptureDo.
type Capture struct {
	mu       sync.Mutex
	attempts []*Attempt
	open     []*teeBody
}

type captureKey struct{}

// WithCapture returns ctx carrying c.
func WithCapture(ctx context.Context, c *Capture) context.Context {
	return context.WithValue(ctx, captureKey{}, c)
}

// Attempts returns copies of the recorded attempts (bodies read so far).
func (c *Capture) Attempts() []Attempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.open {
		t.flush()
	}
	out := make([]Attempt, len(c.attempts))
	for i, a := range c.attempts {
		out[i] = *a
	}
	return out
}

// CaptureDo performs req with client, recording the exchange when ctx
// carries a Capture. body is the request body already set on req.
//
// Every call is guarded against a silent provider (StreamIdle): no
// response headers or no further bytes for that long ends it with a
// retryable provider_unavailable error.
func CaptureDo(ctx context.Context, client *http.Client, req *http.Request, body []byte) (*http.Response, error) {
	var guard *idleGuard
	if d := StreamIdle(ctx); d > 0 {
		rctx, cancel := context.WithCancel(req.Context())
		req = req.WithContext(rctx)
		guard = newIdleGuard(d, cancel)
	}
	resp, err := captureDo(ctx, client, req, body)
	if guard == nil {
		return resp, err
	}
	if err != nil {
		guard.stop()
		if guard.fired.Load() {
			return nil, guard.err()
		}
		return nil, err
	}
	resp.Body = &idleBody{ReadCloser: resp.Body, g: guard}
	return resp, nil
}

func captureDo(ctx context.Context, client *http.Client, req *http.Request, body []byte) (*http.Response, error) {
	c, _ := ctx.Value(captureKey{}).(*Capture)
	if c == nil {
		return client.Do(req)
	}
	u := *req.URL
	u.RawQuery, u.Fragment, u.User = "", "", nil
	a := &Attempt{Method: req.Method, URL: u.String(), StartedAt: time.Now(), RequestBytes: len(body)}
	a.Request, a.RequestTruncated = clip(body)
	c.mu.Lock()
	c.attempts = append(c.attempts, a)
	c.mu.Unlock()
	resp, err := client.Do(req)
	c.mu.Lock()
	defer c.mu.Unlock()
	a.DurationMS = time.Since(a.StartedAt).Milliseconds()
	if err != nil {
		a.Error = redactErrorURLs(err.Error())
		return nil, err
	}
	a.Status = resp.StatusCode
	t := &teeBody{ReadCloser: resp.Body, c: c, a: a}
	c.open = append(c.open, t)
	resp.Body = t
	return resp, nil
}

var errorURLPattern = regexp.MustCompile(`https?://[^\s"'<>]+`)

func redactErrorURLs(msg string) string {
	return errorURLPattern.ReplaceAllStringFunc(msg, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return raw
		}
		u.RawQuery, u.Fragment, u.User = "", "", nil
		return u.String()
	})
}

func clip(b []byte) (string, bool) {
	if len(b) > CaptureLimit {
		return string(b[:CaptureLimit]), true
	}
	return string(b), false
}

// teeBody copies what the adapter reads (up to CaptureLimit) into the
// attempt; the attempt's duration covers the whole streamed response.
type teeBody struct {
	io.ReadCloser
	c      *Capture
	a      *Attempt
	buf    strings.Builder
	n      int
	closed bool
}

func (t *teeBody) Read(p []byte) (int, error) {
	n, err := t.ReadCloser.Read(p)
	if n > 0 {
		t.c.mu.Lock()
		t.n += n
		if room := CaptureLimit - t.buf.Len(); room > 0 {
			t.buf.Write(p[:min(n, room)])
		}
		t.c.mu.Unlock()
	}
	return n, err
}

func (t *teeBody) Close() error {
	t.c.mu.Lock()
	t.flush()
	t.closed = true
	t.c.mu.Unlock()
	return t.ReadCloser.Close()
}

// Snapshot only on inspection or close. The builder is append-only, so the
// returned string remains a stable prefix without copying all earlier bytes
// for every streamed chunk. The caller holds c.mu.
func (t *teeBody) flush() {
	t.a.Response = t.buf.String()
	t.a.ResponseBytes = t.n
	t.a.ResponseTruncated = t.n > t.buf.Len()
	if !t.closed {
		t.a.DurationMS = time.Since(t.a.StartedAt).Milliseconds()
	}
}
