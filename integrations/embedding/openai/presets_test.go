package openai_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/threads3/threads3/integrations/embedding/openai"
)

func TestPresetsAndFromEnv(t *testing.T) {
	t.Setenv("OLLAMA_HOST", "http://127.0.0.1:11434")
	o, err := openai.Ollama("")
	if err != nil || o.Model() != "nomic-embed-text" {
		t.Fatalf("Ollama: %v %v", o, err)
	}
	g, err := openai.Gemini("g-key", "")
	if err != nil || g.Model() != "text-embedding-004" {
		t.Fatalf("Gemini: %v %v", g, err)
	}
	or, err := openai.OpenRouter("or-key", "")
	if err != nil || or.Model() != "openai/text-embedding-3-small" {
		t.Fatalf("OpenRouter: %v %v", or, err)
	}

	for _, spec := range []string{
		"openai:text-embedding-3-large",
		"ollama:mxbai-embed-large",
		"gemini:text-embedding-004",
		"openrouter:openai/text-embedding-3-small",
		"text-embedding-3-small",
	} {
		if _, err := openai.FromEnv(spec); err != nil {
			t.Errorf("FromEnv(%q): %v", spec, err)
		}
	}
	if _, err := openai.FromEnv("unknown:model"); err == nil {
		t.Error("expected error for unknown provider")
	}
}

func TestEmbedImagesAndNormalizeAndRetry(t *testing.T) {
	attempts := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"slow down"}}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[3.0,4.0]}]}`))
	}))
	defer ts.Close()

	e, err := openai.New(openai.Config{
		BaseURL:     ts.URL,
		Model:       "clip",
		ImageFormat: "image_url",
		Normalize:   true,
		Retries:     2,
		Sleep:       func(time.Duration) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	vecs, err := e.EmbedImages(context.Background(), []openai.Image{{Mime: "image/png", Data: []byte{1, 2, 3}}})
	if err != nil || len(vecs) != 1 || attempts != 2 {
		t.Fatalf("EmbedImages: vecs=%v err=%v attempts=%d", vecs, err, attempts)
	}
	if math.Abs(float64(vecs[0][0])-0.6) > 1e-4 || math.Abs(float64(vecs[0][1])-0.8) > 1e-4 {
		t.Fatalf("normalized vector = %v, want [0.6 0.8]", vecs[0])
	}
}
