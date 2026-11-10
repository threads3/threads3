package spa

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestHandler(t *testing.T) {
	h := Handler(Config{Prefix: "/app/", Placeholder: "not built", Root: fstest.MapFS{
		"index.html":  {Data: []byte("index")},
		"assets/a.js": {Data: []byte("js")},
		".gitkeep":    {},
	}})
	get := func(p string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		return w
	}
	if w := get("/app/sessions/x"); w.Body.String() != "index" || w.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("fallback: %q %v", w.Body, w.Header())
	}
	if w := get("/app/assets/a.js"); !strings.Contains(w.Header().Get("Cache-Control"), "immutable") || w.Header().Get("Content-Security-Policy") != CSP {
		t.Fatalf("asset: %v", w.Header())
	}
	if w := get("/app/missing.js"); w.Code != http.StatusNotFound {
		t.Fatalf("missing: %d", w.Code)
	}
	if w := get("/app/.gitkeep"); w.Code != http.StatusNotFound {
		t.Fatalf(".gitkeep: %d", w.Code)
	}
	empty := Handler(Config{Prefix: "/app/", Placeholder: "not built", Root: fstest.MapFS{}})
	w := httptest.NewRecorder()
	empty.ServeHTTP(w, httptest.NewRequest("GET", "/app/", nil))
	if w.Body.String() != "not built" {
		t.Fatalf("placeholder: %q", w.Body)
	}
}
