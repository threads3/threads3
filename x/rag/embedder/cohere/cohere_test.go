package cohere

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestEmbed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/embed" {
			t.Errorf("path %s", r.URL.Path)
		}
		var in map[string]any
		_ = json.NewDecoder(r.Body).Decode(&in)
		if in["output_dimension"] != nil {
			t.Errorf("unexpected output_dimension: %+v", in)
		}
		if in["input_type"] != "search_document" {
			t.Errorf("%+v", in)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"embeddings": map[string]any{"float": [][]float32{{1, 0}, {0, 1}}}})
	}))
	defer srv.Close()
	v, err := (&Embedder{APIKey: "k", BaseURL: srv.URL, Model: "m", Dimensions: 2}).Embed(context.Background(), []string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(v) != 2 {
		t.Fatalf("%v", v)
	}
}
