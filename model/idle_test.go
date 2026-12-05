package model

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/threads3/threads3/schema"
)

func idleServer(t *testing.T, h http.HandlerFunc) *httptest.Server {
	srv := httptest.NewServer(h)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return srv
}

func get(ctx context.Context, url string) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := CaptureDo(ctx, http.DefaultClient, req, nil)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func TestStreamIdle(t *testing.T) {
	stall := make(chan struct{})
	t.Cleanup(func() { close(stall) })
	ctx := WithStreamIdle(context.Background(), 150*time.Millisecond)

	// silent after the first chunk
	srv := idleServer(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-stall:
		case <-r.Context().Done():
		}
	})
	start := time.Now()
	got, err := get(ctx, srv.URL)
	if schema.CodeOf(err) != schema.CodeProviderUnavailable || !schema.IsRetryable(err) || got != "data: one\n\n" || time.Since(start) > 5*time.Second {
		t.Fatalf("stalled stream: %q %v after %s", got, err, time.Since(start))
	}

	// silent before the headers
	srv = idleServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stall:
		case <-r.Context().Done():
		}
	})
	if _, err := get(ctx, srv.URL); schema.CodeOf(err) != schema.CodeProviderUnavailable {
		t.Fatalf("no headers: %v", err)
	}

	// slow but alive: longer than the limit in total, never idle that long
	srv = idleServer(t, func(w http.ResponseWriter, r *http.Request) {
		for range 20 {
			io.WriteString(w, "x")
			w.(http.Flusher).Flush()
			time.Sleep(10 * time.Millisecond)
		}
	})
	if got, err := get(ctx, srv.URL); err != nil || got != "xxxxxxxxxxxxxxxxxxxx" {
		t.Fatalf("live stream: %q %v", got, err)
	}

	// the caller's own cancellation stays a cancellation
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	srv = idleServer(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	if _, err := get(cctx, srv.URL); schema.CodeOf(err) != schema.CodeCancelled {
		t.Fatalf("cancelled: %v (%s)", err, schema.CodeOf(err))
	}

	if StreamIdle(context.Background()) != DefaultStreamIdle || StreamIdle(WithStreamIdle(context.Background(), -1)) != 0 {
		t.Fatal("defaults")
	}
}
