// Package spa serves an embedded single-page web UI (a Vite build) under a
// URL prefix: hashed assets cached for a year, index.html never cached,
// extension-less paths fall back to the index (client routing), security
// headers on every response, and a placeholder page until the UI is built.
package spa

import (
	"bytes"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"
)

// CSP is the default Content-Security-Policy of a UI (no framing, no
// remote origins).
const CSP = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"

// Config is one UI.
type Config struct {
	Root   fs.FS  // the build output (index.html, assets/…)
	Prefix string // e.g. "/app/"
	CSP    string // default CSP
	// Placeholder is the HTML served while Root has no index.html.
	Placeholder string
	// Route may answer a path (relative to Prefix) itself or adjust the
	// headers; it returns true when it wrote the response.
	Route func(name string, w http.ResponseWriter, r *http.Request) bool
}

// Handler serves cfg.
func Handler(cfg Config) http.Handler {
	if cfg.CSP == "" {
		cfg.CSP = CSP
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", cfg.CSP)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			h.Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		name := path.Clean("/" + strings.TrimPrefix(r.URL.Path, strings.TrimSuffix(cfg.Prefix, "/")))
		name = strings.TrimPrefix(name, "/")
		if cfg.Route != nil && cfg.Route(name, w, r) {
			return
		}
		if name == "" || name == "index.html" {
			cfg.index(w, r)
			return
		}
		if b, err := fs.ReadFile(cfg.Root, name); err == nil && name != ".gitkeep" {
			if strings.HasPrefix(name, "assets/") {
				h.Set("Cache-Control", "public, max-age=31536000, immutable")
			}
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(b))
			return
		}
		if path.Ext(name) == "" {
			cfg.index(w, r) // SPA fallback
			return
		}
		http.NotFound(w, r)
	})
}

// Redirect sends exactly "/" to prefix.
func Redirect(prefix string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, prefix, http.StatusFound)
	})
}

// Serve writes static bytes with a content type and cache policy.
func Serve(w http.ResponseWriter, r *http.Request, name, contentType, cache string, data []byte) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", cache)
	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
}

func (cfg Config) index(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-cache")
	b, err := fs.ReadFile(cfg.Root, "index.html")
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			w.Write([]byte(cfg.Placeholder))
		}
		return
	}
	http.ServeContent(w, r, "index.html", time.Time{}, bytes.NewReader(b))
}
