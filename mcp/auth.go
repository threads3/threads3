package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/netguard"
)

var defaultOAuthClient = netguard.Client(netguard.Options{Timeout: 20 * time.Second})

// Authenticator authorizes the HTTP requests of a server connection
// (ServerConfig.Auth): Authorize sets credentials on each request (ctx is
// the caller's, so a host can act per user); Unauthorized sees a 401 and
// reports whether a second try may succeed (a refreshed or new token).
type Authenticator interface {
	Authorize(ctx context.Context, req *http.Request) error
	Unauthorized(ctx context.Context, resp *http.Response) bool
}

// BearerFunc authorizes every request with the bearer token fn returns
// for the request's ctx — per-user credentials a host exchanges for its
// caller ("" = no Authorization header).
type BearerFunc func(ctx context.Context) (string, error)

func (f BearerFunc) Authorize(ctx context.Context, req *http.Request) error {
	tok, err := f(ctx)
	if err == nil && tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return err
}

func (BearerFunc) Unauthorized(context.Context, *http.Response) bool { return false }

// Token is an OAuth access token with what renews it.
type Token struct {
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token,omitempty"`
	Expiry       time.Time `json:"expiry,omitempty"`
}

func (t Token) fresh(now time.Time) bool {
	return t.AccessToken != "" && (t.Expiry.IsZero() || now.Add(30*time.Second).Before(t.Expiry))
}

// TokenStore keeps OAuth tokens by key (OAuth.Key: e.g. one per user).
// Load returns ok=false when there is none.
type TokenStore interface {
	Load(ctx context.Context, key string) (tok Token, ok bool, err error)
	Save(ctx context.Context, key string, tok Token) error
}

// MemoryTokens is an in-process TokenStore.
type MemoryTokens struct {
	mu sync.Mutex
	m  map[string]Token
}

func (s *MemoryTokens) Load(_ context.Context, key string) (Token, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.m[key]
	return t, ok, nil
}

func (s *MemoryTokens) Save(_ context.Context, key string, t Token) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[string]Token{}
	}
	s.m[key] = t
	return nil
}

// OAuth is an OAuth 2.1 Authenticator: a stored token is used while fresh,
// renewed with its refresh token, else (with a client secret) obtained by
// the client_credentials grant (machine-to-machine). The token endpoint is
// TokenURL or discovered from the server's 401 (WWW-Authenticate
// resource_metadata → RFC 9728 protected-resource metadata → RFC 8414
// authorization-server metadata). Interactive grants (authorization code
// with a browser) belong to the host: it runs the flow and Saves the
// resulting Token under the caller's key.
type OAuth struct {
	TokenURL     string
	ClientID     string
	ClientSecret string
	Scopes       []string
	// Store keeps tokens (default: in memory); Key names the caller's
	// token (default: one shared token).
	Store TokenStore
	Key   func(ctx context.Context) string
	// HTTPClient talks to the authorization server (default: SSRF-guarded
	// netguard.Client blocking private/loopback/metadata addresses; supply
	// a custom client to reach private/local auth servers).
	HTTPClient *http.Client

	mu        sync.Mutex
	endpoint  string
	now       func() time.Time
	renewMu   sync.Mutex
	renewLock map[string]*sync.Mutex
}

func (o *OAuth) keyLock(key string) *sync.Mutex {
	o.renewMu.Lock()
	defer o.renewMu.Unlock()
	if o.renewLock == nil {
		o.renewLock = map[string]*sync.Mutex{}
	}
	l := o.renewLock[key]
	if l == nil {
		l = &sync.Mutex{}
		o.renewLock[key] = l
	}
	return l
}

func (o *OAuth) key(ctx context.Context) string {
	if o.Key == nil {
		return ""
	}
	return o.Key(ctx)
}

func (o *OAuth) store() TokenStore {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.Store == nil {
		o.Store = &MemoryTokens{}
	}
	return o.Store
}

func (o *OAuth) clock() time.Time {
	if o.now != nil {
		return o.now()
	}
	return time.Now()
}

func (o *OAuth) client() *http.Client {
	if o.HTTPClient != nil {
		return o.HTTPClient
	}
	return defaultOAuthClient
}

func (o *OAuth) Authorize(ctx context.Context, req *http.Request) error {
	key := o.key(ctx)
	tok, ok, err := o.store().Load(ctx, key)
	if err != nil {
		return err
	}
	if !ok || !tok.fresh(o.clock()) {
		lk := o.keyLock(key)
		lk.Lock()
		// Double-check: another concurrent caller for the same key may have
		// already rotated the refresh token while we waited.
		tok, ok, err = o.store().Load(ctx, key)
		if err != nil {
			lk.Unlock()
			return err
		}
		if !ok || !tok.fresh(o.clock()) {
			tok, err = o.renew(ctx, tok)
		}
		lk.Unlock()
		if err != nil {
			if errors.Is(err, errNoEndpoint) {
				return nil // unknown yet: the server's 401 names it
			}
			return err
		}
	}
	req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	return nil
}

// Unauthorized forgets the rejected token and learns the token endpoint
// from the challenge; the retry renews.
func (o *OAuth) Unauthorized(ctx context.Context, resp *http.Response) bool {
	if o.tokenURL() == "" {
		ep, err := o.discover(ctx, resp)
		if err != nil {
			return false
		}
		o.mu.Lock()
		o.endpoint = ep
		o.mu.Unlock()
	}
	key := o.key(ctx)
	tok, _, err := o.store().Load(ctx, key)
	if err != nil {
		return false
	}
	tok.AccessToken, tok.Expiry = "", time.Time{}
	if o.store().Save(ctx, key, tok) != nil {
		return false
	}
	return tok.RefreshToken != "" || o.ClientSecret != ""
}

var errNoEndpoint = errors.New("mcp oauth: no token endpoint")

func (o *OAuth) tokenURL() string {
	if o.TokenURL != "" {
		return o.TokenURL
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.endpoint
}

// renew refreshes tok or, without a refresh token, runs client_credentials.
func (o *OAuth) renew(ctx context.Context, tok Token) (Token, error) {
	ep := o.tokenURL()
	if ep == "" {
		return Token{}, errNoEndpoint
	}
	form := url.Values{"client_id": {o.ClientID}}
	switch {
	case tok.RefreshToken != "":
		form.Set("grant_type", "refresh_token")
		form.Set("refresh_token", tok.RefreshToken)
	case o.ClientSecret != "":
		form.Set("grant_type", "client_credentials")
	default:
		return Token{}, fmt.Errorf("mcp oauth: no token for this caller (run the authorization flow and save it)")
	}
	if o.ClientSecret != "" {
		form.Set("client_secret", o.ClientSecret)
	}
	if len(o.Scopes) > 0 {
		form.Set("scope", strings.Join(o.Scopes, " "))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := o.client().Do(req)
	if err != nil {
		return Token{}, fmt.Errorf("mcp oauth: token request: %w", err)
	}
	defer resp.Body.Close()
	var body struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		Error        string `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil || resp.StatusCode != http.StatusOK || body.AccessToken == "" {
		return Token{}, fmt.Errorf("mcp oauth: token endpoint: status %d %s", resp.StatusCode, body.Error)
	}
	out := Token{AccessToken: body.AccessToken, RefreshToken: body.RefreshToken}
	if out.RefreshToken == "" {
		out.RefreshToken = tok.RefreshToken // a refresh may not rotate it
	}
	if body.ExpiresIn > 0 {
		out.Expiry = o.clock().Add(time.Duration(body.ExpiresIn) * time.Second)
	}
	return out, o.store().Save(ctx, o.key(ctx), out)
}

func validHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("mcp oauth: invalid endpoint URL %q", raw)
	}
	return u, nil
}

// discover finds the token endpoint from a 401's resource_metadata.
func (o *OAuth) discover(ctx context.Context, resp *http.Response) (string, error) {
	meta := challengeParam(resp.Header.Get("WWW-Authenticate"), "resource_metadata")
	if meta == "" {
		return "", errNoEndpoint
	}
	if _, err := validHTTPURL(meta); err != nil {
		return "", err
	}
	var pr struct {
		AuthorizationServers []string `json:"authorization_servers"`
	}
	if err := o.getJSON(ctx, meta, &pr); err != nil || len(pr.AuthorizationServers) == 0 {
		return "", fmt.Errorf("mcp oauth: protected resource metadata: %v", err)
	}
	issuer, err := validHTTPURL(pr.AuthorizationServers[0])
	if err != nil {
		return "", err
	}
	// RFC 8414: /.well-known/oauth-authorization-server inserted before the issuer path
	wk := *issuer
	wk.Path = "/.well-known/oauth-authorization-server" + strings.TrimSuffix(issuer.Path, "/")
	var as struct {
		TokenEndpoint string `json:"token_endpoint"`
	}
	if err := o.getJSON(ctx, wk.String(), &as); err != nil || as.TokenEndpoint == "" {
		return "", fmt.Errorf("mcp oauth: authorization server metadata: %v", err)
	}
	if _, err := validHTTPURL(as.TokenEndpoint); err != nil {
		return "", err
	}
	return as.TokenEndpoint, nil
}

func (o *OAuth) getJSON(ctx context.Context, u string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := o.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", u, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(v)
}

// challengeParam reads one auth-param of a WWW-Authenticate challenge.
func challengeParam(h, name string) string {
	for _, part := range strings.Split(h, ",") {
		part = strings.TrimSpace(part)
		if i := strings.IndexByte(part, ' '); i > 0 && !strings.Contains(part[:i], "=") {
			part = strings.TrimSpace(part[i+1:]) // the scheme ("Bearer ") before the first param
		}
		if k, v, ok := strings.Cut(part, "="); ok && strings.EqualFold(strings.TrimSpace(k), name) {
			return strings.Trim(strings.TrimSpace(v), `"`)
		}
	}
	return ""
}
