package serve

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/log"
)

func TestDevUIEmbeddedAssets(t *testing.T) {
	s, err := New(Config{Agents: NewRegistry(), Store: log.NewMemory(), Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, path := range []string{"/v1/dev/", "/v1/dev/app.js", "/v1/dev/app.css"} {
		r := httptest.NewRequest("GET", path, nil)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("%s status %d", path, w.Code)
		}
		if csp := w.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'self'") || strings.Contains(csp, "unsafe-inline") {
			t.Fatalf("%s CSP %q", path, csp)
		}
	}
	r := httptest.NewRequest("GET", "/v1/dev/../secret", nil)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code == 200 {
		t.Fatal("path traversal served")
	}
}

func TestDevUIMountDoesNotHideAPI(t *testing.T) {
	s, err := New(Config{Agents: NewRegistry(), Store: log.NewMemory(), Workers: 1, Surfaces: []Surface{SurfaceDev}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := httptest.NewRequest("GET", "/v1/dev/threads", nil)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("threads API status %d type %q body %q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
}
