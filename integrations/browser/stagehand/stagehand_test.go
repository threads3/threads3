package stagehand

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestProviderAgainstAFakeStagehand(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.Header.Get("x-bb-api-key") != "bb" || r.Header.Get("x-bb-project-id") != "proj" || r.Header.Get("x-model-api-key") != "mk" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"success":false,"message":"bad key"}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		reply := func(data any) { _ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data}) }
		switch {
		case r.URL.Path == "/v1/sessions/start":
			reply(map[string]any{"sessionId": "s1", "available": true})
		case strings.HasSuffix(r.URL.Path, "/navigate"):
			reply(map[string]any{"result": nil})
		case strings.HasSuffix(r.URL.Path, "/act"):
			reply(map[string]any{"result": map[string]any{"success": true, "message": "done", "actionDescription": "clicked " + body["input"].(string), "actions": []any{}}})
		case strings.HasSuffix(r.URL.Path, "/extract"):
			reply(map[string]any{"result": map[string]any{"price": 42}})
		case strings.HasSuffix(r.URL.Path, "/observe"):
			reply(map[string]any{"result": []any{map[string]any{"selector": "#buy", "description": "Buy button", "method": "click"}}})
		case strings.HasSuffix(r.URL.Path, "/end"):
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		}
	}))
	defer srv.Close()
	p := &Provider{APIKey: "bb", ProjectID: "proj", ModelAPIKey: "mk", URL: srv.URL}
	ctx := context.Background()
	s, err := p.Open(ctx, "thread:t")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Navigate(ctx, "https://shop.example.com"); err != nil {
		t.Fatal(err)
	}
	if out, err := s.Act(ctx, "Buy"); err != nil || !strings.Contains(out, "clicked Buy") {
		t.Fatalf("act %q %v", out, err)
	}
	if out, err := s.Extract(ctx, "price"); err != nil || out != `{"price":42}` {
		t.Fatalf("extract %q %v", out, err)
	}
	if out, err := s.Observe(ctx); err != nil || !strings.Contains(out, "Buy button (click)") {
		t.Fatalf("observe %q %v", out, err)
	}
	if _, err := s.Screenshot(ctx); err == nil {
		t.Fatal("screenshot is unsupported")
	}
	if _, err := p.Open(ctx, "thread:t"); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(ctx, "thread:t"); err != nil {
		t.Fatal(err)
	}
	if strings.Count(strings.Join(paths, ","), "/v1/sessions/start") != 1 || paths[len(paths)-1] != "/v1/sessions/s1/end" {
		t.Fatalf("paths %v", paths)
	}
	bad := &Provider{APIKey: "x", URL: srv.URL}
	if _, err := bad.Open(ctx, "k"); err == nil || !strings.Contains(err.Error(), "bad key") {
		t.Fatalf("auth error: %v", err)
	}
}
