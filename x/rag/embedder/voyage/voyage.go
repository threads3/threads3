// Package voyage is a Voyage embed adapter for x/rag.
package voyage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	xrag "github.com/threads3/threads3/x/rag"
	"io"
	"net/http"
	"sort"
	"strings"
)

type Embedder struct {
	APIKey, BaseURL, Model string
	Dimensions             int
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
	return "https://api.voyageai.com"
}
func (e *Embedder) Dim() int { return e.Dimensions }
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	if e.Model == "" {
		return nil, errors.New("voyage: model required")
	}
	body := map[string]any{"model": e.Model, "input": texts}
	if e.Dimensions > 0 {
		body["output_dimension"] = e.Dimensions
	}
	var out struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := e.post(ctx, "/v1/embeddings", body, &out); err != nil {
		return nil, err
	}
	if len(out.Data) != len(texts) {
		return nil, fmt.Errorf("voyage: %d embeddings for %d texts", len(out.Data), len(texts))
	}
	sort.Slice(out.Data, func(i, j int) bool { return out.Data[i].Index < out.Data[j].Index })
	vecs := make([][]float32, len(texts))
	for i, r := range out.Data {
		if r.Index != i {
			return nil, fmt.Errorf("voyage: bad embedding index %d", r.Index)
		}
		if e.Dimensions > 0 && len(r.Embedding) != e.Dimensions {
			return nil, fmt.Errorf("voyage: vector dim %d want %d", len(r.Embedding), e.Dimensions)
		}
		vecs[i] = r.Embedding
	}
	return vecs, nil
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
		return fmt.Errorf("voyage: HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(data, out)
}

var _ xrag.Embedder = (*Embedder)(nil)
