package agenthttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenthttp"
	"github.com/threads3/threads3/integrations/model/fake"
)

func TestMiddlewareChainAuthRateLimitCORS(t *testing.T) {
	a, err := agentkit.New(fake.Script(fake.Reply("ok"), fake.Reply("ok2")))
	if err != nil {
		t.Fatal(err)
	}
	base := agenthttp.New(a, agenthttp.Options{
		Context: func(r *http.Request) any {
			p, _ := agenthttp.PrincipalFrom(r.Context())
			return p
		},
	})
	h := agenthttp.Chain(
		base,
		agenthttp.WithCORS("https://app.example.com"),
		agenthttp.WithBearerAuth("secret-tok"),
		agenthttp.WithRateLimit(0.01, 1),
		agenthttp.WithConcurrencyLimit(2),
	)

	// Preflight OPTIONS allowed for whitelisted origin.
	pre := httptest.NewRequest(http.MethodOptions, "/chat", nil)
	pre.Header.Set("Origin", "https://app.example.com")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, pre)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("preflight: %d %v", rec.Code, rec.Header())
	}

	// Missing bearer token -> 401.
	req := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"prompt":"hi"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth: got %d, want 401", rec.Code)
	}

	// Authorized request succeeds, second immediate request hits rate limit -> 429.
	req = httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"prompt":"hi"}`))
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("auth request: %d %s", rec.Code, rec.Body.String())
	}
	req2 := httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"prompt":"hi again"}`))
	req2.Header.Set("Authorization", "Bearer secret-tok")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("rate limit: got %d, want 429", rec2.Code)
	}
}

func TestWithAuthPrincipalAndConcurrencyLimit(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var gotPrincipal any
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPrincipal, _ = agenthttp.PrincipalFrom(r.Context())
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	})
	h := agenthttp.Chain(
		inner,
		agenthttp.WithAuth(func(r *http.Request) (any, bool) {
			if r.Header.Get("X-User") == "alice" {
				return "user:alice", true
			}
			return nil, false
		}),
		agenthttp.WithConcurrencyLimit(1),
	)

	// Rejected by custom auth.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// In-flight request blocks second concurrent request with 503.
	done := make(chan int, 1)
	go func() {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("X-User", "alice")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		done <- w.Code
	}()
	<-started

	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("X-User", "alice")
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, r2)
	if w2.Code != http.StatusServiceUnavailable {
		t.Fatalf("concurrency limit: got %d, want 503", w2.Code)
	}
	close(release)
	if code := <-done; code != http.StatusOK || gotPrincipal != "user:alice" {
		t.Fatalf("code=%d principal=%v", code, gotPrincipal)
	}
}
