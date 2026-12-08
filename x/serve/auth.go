package serve

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
)

// Principal is the authenticated caller. Tenant and User are the first two
// hierarchical thread-id segments; Scopes use threads3 service scope names.
type Principal struct {
	Tenant string   `json:"tenant"`
	User   string   `json:"user"`
	Scopes []string `json:"scopes,omitempty"`
}

type principalContextKey struct{}

func contextWithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, p)
}

func principalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalContextKey{}).(Principal)
	return p, ok
}

// Authenticator identifies an HTTP caller.
type Authenticator interface {
	Authenticate(context.Context, *http.Request) (Principal, error)
}

// AuthFunc adapts a function to Authenticator.
type AuthFunc func(context.Context, *http.Request) (Principal, error)

func (f AuthFunc) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	return f(ctx, r)
}

var (
	// ErrUnauthenticated means credentials are missing or invalid.
	ErrUnauthenticated = errors.New("serve: unauthenticated")
	// ErrForbidden means the principal lacks the scope or thread namespace.
	ErrForbidden = errors.New("serve: forbidden")
)

// BearerAuth accepts static bearer tokens. It is suitable for tests and small
// deployments; OIDC/mTLS authenticators can implement Authenticator externally.
func BearerAuth(tokens map[string]Principal) Authenticator {
	return AuthFunc(func(_ context.Context, r *http.Request) (Principal, error) {
		h := r.Header.Get("Authorization")
		token, ok := strings.CutPrefix(h, "Bearer ")
		if !ok {
			return Principal{}, ErrUnauthenticated
		}
		for want, p := range tokens {
			if subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
				if p.Tenant == "" || p.User == "" {
					return Principal{}, ErrUnauthenticated
				}
				return p, nil
			}
		}
		return Principal{}, ErrUnauthenticated
	})
}

func hasScope(p Principal, want string) bool {
	for _, s := range p.Scopes {
		if s == "*" || s == want || (strings.HasSuffix(s, ":*") && strings.HasPrefix(want, strings.TrimSuffix(s, "*"))) {
			return true
		}
	}
	return false
}

const (
	ScopeRead    = "threads:read"
	ScopeWrite   = "threads:write"
	ScopeApprove = "threads:approve"
	ScopeAdmin   = "tenant:admin"
)

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, scope string) bool {
	if s.cfg.Auth == nil {
		return true
	}
	p, err := s.cfg.Auth.Authenticate(r.Context(), r)
	if err != nil || !hasScope(p, scope) && !hasScope(p, ScopeAdmin) {
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		} else {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
		}
		return false
	}
	if id := r.PathValue("id"); id != "" {
		checkID := id
		if info, statErr := s.cfg.Store.Stat(r.Context(), id); statErr == nil {
			checkID = info.Header.ID
		}
		if !principalThreadAccess(p, checkID) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "serve: thread not found"})
			return false
		}
	}
	return true
}

func principalThreadAccess(p Principal, thread string) bool {
	parts := strings.Split(thread, "/")
	if len(parts) < 2 || parts[0] != p.Tenant {
		return false
	}
	return parts[1] == p.User || hasScope(p, ScopeAdmin)
}

func (s *Server) principalCanThread(ctx context.Context, r *http.Request, id string) bool {
	if s.cfg.Auth == nil || id == "" {
		return true
	}
	checkID := id
	if info, statErr := s.cfg.Store.Stat(ctx, id); statErr == nil {
		checkID = info.Header.ID
	}
	p, err := s.cfg.Auth.Authenticate(ctx, r)
	return err == nil && principalThreadAccess(p, checkID)
}

func (s *Server) authorizeThreadID(w http.ResponseWriter, r *http.Request, id string) bool {
	if !s.authorize(w, r, ScopeWrite) {
		return false
	}
	if s.cfg.Auth == nil || id == "" {
		return true
	}
	checkID := id
	if info, statErr := s.cfg.Store.Stat(r.Context(), id); statErr == nil {
		checkID = info.Header.ID
	}
	p, err := s.cfg.Auth.Authenticate(r.Context(), r)
	if err != nil || !principalThreadAccess(p, checkID) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "serve: thread not found"})
		return false
	}
	return true
}
