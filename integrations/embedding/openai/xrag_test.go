package openai_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/threads3/threads3/integrations/embedding/openai"
	"github.com/threads3/threads3/x/rag/embeddertest"
)

func TestEmbedderXragContract(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input []string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		out := map[string]any{"data": make([]map[string]any, len(req.Input))}
		for i := range req.Input {
			out["data"].([]map[string]any)[i] = map[string]any{"index": i, "embedding": []float32{1, 0, 0}}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	e, err := openai.New(openai.Config{BaseURL: srv.URL, Model: "test", Dimensions: 3, Retries: -1})
	if err != nil {
		t.Fatal(err)
	}
	embeddertest.Run(t, e)
}
