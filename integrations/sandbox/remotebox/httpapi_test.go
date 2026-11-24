package remotebox_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/integrations/sandbox/remotebox"
)

func TestHTTPClientAndErrors(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("X-Extra") != "1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"bad auth"}`))
			return
		}
		switch r.URL.Path {
		case "/json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/raw":
			_, _ = w.Write([]byte("raw-bytes"))
		case "/err-msg":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"message":"bad input"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("plain not found"))
		}
	}))
	defer ts.Close()

	c := &remotebox.HTTP{
		Provider: "testbox",
		BaseURL:  ts.URL,
		Token:    "tok",
		Header:   map[string]string{"X-Extra": "1"},
		Client:   ts.Client(),
	}
	ctx := context.Background()

	var out struct {
		OK bool `json:"ok"`
	}
	if err := c.Do(ctx, http.MethodPost, "/json", map[string]string{"a": "b"}, "", &out); err != nil || !out.OK {
		t.Fatalf("JSON Do: %v %+v", err, out)
	}

	var raw []byte
	if err := c.Do(ctx, http.MethodPost, "/raw", strings.NewReader("hi"), "text/plain", &raw); err != nil || string(raw) != "raw-bytes" {
		t.Fatalf("raw Do: %v %q", err, raw)
	}

	err := c.Do(ctx, http.MethodGet, "/err-msg", nil, "", nil)
	var apiErr *remotebox.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 400 || apiErr.Message != "bad input" || !strings.Contains(apiErr.Error(), "testbox: HTTP 400") {
		t.Fatalf("err-msg: %v", err)
	}

	err = c.Do(ctx, http.MethodGet, "/missing", nil, "", nil)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 || apiErr.Message != "plain not found" {
		t.Fatalf("missing: %v", err)
	}
}
