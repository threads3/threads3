// Package cohere is a Cohere reranker adapter for x/rag.
package cohere

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	xrag "github.com/threads3/threads3/x/rag"
	"io"
	"net/http"
	"strings"
)

type Reranker struct {
	APIKey, BaseURL, Model string
	TopN                   int
	HTTPClient             *http.Client
}

func (r *Reranker) client() *http.Client {
	if r.HTTPClient != nil {
		return r.HTTPClient
	}
	return http.DefaultClient
}
func (r *Reranker) base() string {
	if r.BaseURL != "" {
		return strings.TrimRight(r.BaseURL, "/")
	}
	return "https://api.cohere.com"
}
func (r *Reranker) Rerank(ctx context.Context, query string, hits []xrag.Hit) ([]xrag.Hit, error) {
	if len(hits) == 0 {
		return nil, nil
	}
	if query == "" {
		return nil, errors.New("cohere: empty query")
	}
	if r.Model == "" {
		return nil, errors.New("cohere: model required")
	}
	docs := make([]string, len(hits))
	for i, h := range hits {
		docs[i] = h.Document.Content
	}
	body := map[string]any{"model": r.Model, "query": query, "documents": docs}
	topN := r.TopN
	if topN <= 0 || topN > len(hits) {
		topN = len(hits)
	}
	body["top_n"] = topN
	var rows []struct {
		Index int     `json:"index"`
		Score float64 `json:"relevance_score"`
	}
	var raw json.RawMessage
	if err := r.post(ctx, "/v2/rerank", body, &raw); err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	key := "results"
	if len(obj[key]) == 0 {
		return nil, errors.New("cohere: malformed rerank response")
	}
	if err := json.Unmarshal(obj[key], &rows); err != nil {
		return nil, err
	}
	out := make([]xrag.Hit, 0, len(rows))
	seen := map[int]bool{}
	for _, row := range rows {
		if row.Index < 0 || row.Index >= len(hits) || seen[row.Index] {
			continue
		}
		seen[row.Index] = true
		h := hits[row.Index]
		h.Score = row.Score
		out = append(out, h)
	}
	return out, nil
}
func (r *Reranker) post(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base()+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if r.APIKey != "" {
		req.Header.Set("authorization", "Bearer "+r.APIKey)
	}
	res, err := r.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("cohere: HTTP %d", res.StatusCode)
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

var _ xrag.Reranker = (*Reranker)(nil)
