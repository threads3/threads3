// Package cohere is a Cohere embed adapter for x/rag.
package cohere

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Embedder calls Cohere's /v2/embed endpoint.
type Embedder struct {
	APIKey                 string
	BaseURL                string // default https://api.cohere.com
	Model                  string
	InputType              string // default search_document
	Dimensions             int
	RequestOutputDimension bool // for models that support output_dimension
	HTTPClient             *http.Client
}

func (e *Embedder) client() *http.Client {
	if e.HTTPClient != nil {
		return e.HTTPClient
	}
	return http.DefaultClient
}
func (e *Embedder) base() string {
	if e.BaseURL != "" {
		return strings.TrimRight(e.BaseURL, "/")
	}
	return "https://api.cohere.com"
}

// Dim implements xrag.Embedder.
func (e *Embedder) Dim() int { return e.Dimensions }

// Embed implements xrag.Embedder.
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	if e.Model == "" {
		return nil, errors.New("cohere: model required")
	}
	inputType := e.InputType
	if inputType == "" {
		inputType = "search_document"
	}
	body := map[string]any{"model": e.Model, "texts": texts, "input_type": inputType, "embedding_types": []string{"float"}}
	if e.Dimensions > 0 && e.RequestOutputDimension {
		body["output_dimension"] = e.Dimensions
	}
	var out struct {
		Embeddings struct {
			Float [][]float32 `json:"float"`
		} `json:"embeddings"`
	}
	if err := e.post(ctx, "/v2/embed", body, &out); err != nil {
		return nil, err
	}
	if len(out.Embeddings.Float) != len(texts) {
		return nil, fmt.Errorf("cohere: %d embeddings for %d texts", len(out.Embeddings.Float), len(texts))
	}
	for i, v := range out.Embeddings.Float {
		if e.Dimensions > 0 && len(v) != e.Dimensions {
			return nil, fmt.Errorf("cohere: vector %d dim %d want %d", i, len(v), e.Dimensions)
		}
	}
	return out.Embeddings.Float, nil
}

func (e *Embedder) post(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.base()+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if e.APIKey != "" {
		req.Header.Set("authorization", "Bearer "+e.APIKey)
	}
	res, err := e.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("cohere: HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(data, out)
}

var _ xrag.Embedder = (*Embedder)(nil)
