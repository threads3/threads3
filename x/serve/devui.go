package serve

import (
	"embed"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
)

//go:embed devui/*
var devUIFiles embed.FS

// devUIHandler serves only static, same-origin assets. The API remains the
// trust boundary: the shell contains no thread data and rendering uses text.
func devUIHandler() http.Handler {
	sub, err := fs.Sub(devUIFiles, "devui")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err != nil {
			http.Error(w, "dev UI unavailable", http.StatusInternalServerError)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/v1/dev/")
		if name == "" {
			name = "index.html"
		}
		name = path.Clean(name)
		if name == "." || strings.HasPrefix(name, "../") || strings.Contains(name, "/../") {
			http.NotFound(w, r)
			return
		}
		data, err := fs.ReadFile(sub, name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		if ct := mime.TypeByExtension(path.Ext(name)); ct != "" {
			h.Set("Content-Type", ct)
		}
		_, _ = w.Write(data)
	})
}
