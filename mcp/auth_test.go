package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/internal/mcptest"
)

// oauthServer is an MCP server behind bearer auth plus its authorization
// server: the 401 names the protected-resource metadata, which names the
// issuer, whose metadata names the token endpoint.
type oauthServer struct {
	hs      *httptest.Server
	valid   atomic.Value // the access token accepted now
	issued  atomic.Int32
	grants  []string
	refresh string
}

func newOAuthServer(t *testing.T) *oauthServer {
	o := &oauthServer{refresh: "r1"}
	o.valid.Store("")
	mcpH := (&mcptest.Server{Era: mcptest.Modern}).Handler()
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if tok := o.valid.Load().(string); tok == "" || r.Header.Get("Authorization") != "Bearer "+tok {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="invalid_token", resource_metadata="%s/.well-known/oauth-protected-resource/mcp"`, o.hs.URL))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mcpH.ServeHTTP(w, r)
	})
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"resource": o.hs.URL + "/mcp", "authorization_servers": []string{o.hs.URL + "/auth"}})
	})
	mux.HandleFunc("/.well-known/oauth-authorization-server/auth", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"issuer": o.hs.URL + "/auth", "token_endpoint": o.hs.URL + "/auth/token"})
	})
	mux.HandleFunc("/auth/token", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		o.grants = append(o.grants, r.Form.Get("grant_type"))
		ok := r.Form.Get("grant_type") == "client_credentials" && r.Form.Get("client_secret") == "s3cret" ||
			r.Form.Get("grant_type") == "refresh_token" && r.Form.Get("refresh_token") == o.refresh
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
			return
		}
		tok := fmt.Sprintf("at%d", o.issued.Add(1))
		o.valid.Store(tok)
		json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "refresh_token": o.refresh, "expires_in": 3600})
	})
	o.hs = httptest.NewServer(mux)
	t.Cleanup(o.hs.Close)
	return o
}

func connectWith(t *testing.T, url string, auth Authenticator) *Server {
	t.Helper()
	srv, err := Connect(context.Background(), ServerConfig{Name: "oauth", URL: url, Auth: auth}, Options{ProbeTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(srv.Close)
	return srv
}

// Machine-to-machine: the token endpoint is discovered from the 401, a
// client_credentials token is obtained, and a token the server stops
// accepting is replaced on the next call.
func TestOAuthClientCredentialsWithDiscovery(t *testing.T) {
	o := newOAuthServer(t)
	auth := &OAuth{ClientID: "c", ClientSecret: "s3cret", HTTPClient: o.hs.Client()}
	srv := connectWith(t, o.hs.URL+"/mcp", auth)
	if res, err := srv.CallTool(context.Background(), "echo", map[string]any{"a": "b"}); err != nil || !strings.Contains(textOf(res), "b") {
		t.Fatalf("call: %v %q", err, textOf(res))
	}
	o.valid.Store("rotated-away") // the server revokes at1
	if _, err := srv.CallTool(context.Background(), "echo", map[string]any{"a": "c"}); err != nil {
		t.Fatalf("call after revocation: %v", err)
	}
	if o.grants[0] != "client_credentials" || o.grants[len(o.grants)-1] != "refresh_token" {
		t.Fatalf("grants = %v", o.grants)
	}
}

// Per-user tokens: the host ran the interactive flow for alice and saved
// her token; bob has none and is refused instead of borrowing hers.
func TestOAuthPerUserTokens(t *testing.T) {
	o := newOAuthServer(t)
	store := &MemoryTokens{}
	type userKey struct{}
	auth := &OAuth{ClientID: "c", TokenURL: o.hs.URL + "/auth/token", Store: store, HTTPClient: o.hs.Client(),
		Key: func(ctx context.Context) string { u, _ := ctx.Value(userKey{}).(string); return u }}
	o.valid.Store("alice-at")
	store.Save(context.Background(), "alice", Token{AccessToken: "alice-at", RefreshToken: "r1", Expiry: time.Now().Add(time.Hour)})
	alice := context.WithValue(context.Background(), userKey{}, "alice")
	srv, err := Connect(alice, ServerConfig{Name: "oauth", URL: o.hs.URL + "/mcp", Auth: auth}, Options{ProbeTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("connect as alice: %v", err)
	}
	defer srv.Close()
	if _, err := srv.CallTool(alice, "echo", map[string]any{"a": "b"}); err != nil {
		t.Fatalf("alice: %v", err)
	}
	bob := context.WithValue(context.Background(), userKey{}, "bob")
	if _, err := srv.CallTool(bob, "echo", map[string]any{"a": "b"}); err == nil || !strings.Contains(err.Error(), "authorization flow") {
		t.Fatalf("bob borrowed a token: %v", err)
	}
}

func TestChallengeParam(t *testing.T) {
	h := `Bearer error="invalid_token", resource_metadata="https://x/.well-known/oauth-protected-resource"`
	if got := challengeParam(h, "resource_metadata"); got != "https://x/.well-known/oauth-protected-resource" {
		t.Fatalf("got %q", got)
	}
	if got := challengeParam(h, "error"); got != "invalid_token" {
		t.Fatalf("got %q", got)
	}
}

// Default OAuth HTTP client blocks private/loopback SSRF targets returned in
// untrusted 401 WWW-Authenticate resource_metadata headers.
func TestOAuthDefaultClientBlocksPrivateSSRF(t *testing.T) {
	o := newOAuthServer(t)
	auth := &OAuth{ClientID: "c", ClientSecret: "s3cret"} // nil HTTPClient -> default netguard client
	resp := &http.Response{
		StatusCode: http.StatusUnauthorized,
		Header: http.Header{
			"Www-Authenticate": {fmt.Sprintf(`Bearer resource_metadata="%s/.well-known/oauth-protected-resource/mcp"`, o.hs.URL)},
		},
	}
	if auth.Unauthorized(context.Background(), resp) {
		t.Fatal("default OAuth client must refuse loopback discovery URL")
	}
}

// Concurrent callers sharing an expired token coalesce into a single refresh
// request (preventing OAuth 2.1 refresh-token-rotation replay revocations).
func TestOAuthConcurrentRefreshCoalesces(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(25 * time.Millisecond)
		n := hits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  fmt.Sprintf("fresh-%d", n),
			"refresh_token": fmt.Sprintf("rot-%d", n),
			"expires_in":    3600,
		})
	}))
	defer srv.Close()

	st := &MemoryTokens{}
	_ = st.Save(context.Background(), "u1", Token{
		AccessToken:  "stale",
		RefreshToken: "r0",
		Expiry:       time.Now().Add(-time.Minute),
	})
	auth := &OAuth{
		ClientID:   "c",
		TokenURL:   srv.URL,
		Store:      st,
		Key:        func(context.Context) string { return "u1" },
		HTTPClient: srv.Client(),
	}

	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, "https://example.com/mcp", nil)
			if err := auth.Authorize(context.Background(), req); err != nil {
				t.Errorf("authorize: %v", err)
			}
			if req.Header.Get("Authorization") != "Bearer fresh-1" {
				t.Errorf("got auth %q, want Bearer fresh-1", req.Header.Get("Authorization"))
			}
		}()
	}
	wg.Wait()
	if got := hits.Load(); got != 1 {
		t.Fatalf("token endpoint hit %d times, want 1", got)
	}
}

func TestReadSSEResponseCapsEventSize(t *testing.T) {
	// Stream continuous data: lines exceeding maxSSEDataBytes without a blank line.
	chunk := "data: " + strings.Repeat("x", 1<<16) + "\n"
	big := strings.Repeat(chunk, (maxSSEDataBytes/(1<<16))+2) + "\n"
	if _, err := readSSEResponse(strings.NewReader(big), nil); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected SSE size cap error, got %v", err)
	}
}
