package rag

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/threads3/framework/internal/clip"
)

// Reranker scores documents against a query with a rerank model (0–1,
// one score per document, in order).
type Reranker interface {
	Rerank(ctx context.Context, query string, docs []string) ([]float64, error)
}

// HTTPReranker calls a /rerank endpoint in the Cohere / Jina format
// ({model, query, documents} → results[{index, relevance_score}]), which
// SiliconFlow, vLLM, Xinference and most gateways serve; TEI's bare array
// and DashScope's output.results are read too.
type HTTPReranker struct {
	BaseURL, Key, ModelName string
	Client                  *http.Client
}

// Rerank implements Reranker.
func (r *HTTPReranker) Rerank(ctx context.Context, query string, docs []string) ([]float64, error) {
	payload, _ := json.Marshal(map[string]any{"model": r.ModelName, "query": query, "documents": docs, "top_n": len(docs), "return_documents": false})
	client := r.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.BaseURL, "/")+"/rerank", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if r.Key != "" {
			req.Header.Set("Authorization", "Bearer "+r.Key)
		}
		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("HTTP %d %s", resp.StatusCode, clip.Runes(string(b), 120))
			continue
		}
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("rerank request failed: HTTP %d %s", resp.StatusCode, clip.Runes(string(b), 200))
		}
		return parseRerank(b, len(docs))
	}
	return nil, fmt.Errorf("rerank request failed after retries: %v", lastErr)
}

type rerankItem struct {
	Index          int      `json:"index"`
	RelevanceScore *float64 `json:"relevance_score"`
	Score          *float64 `json:"score"`
}

func parseRerank(b []byte, n int) ([]float64, error) {
	var r struct {
		Results []rerankItem `json:"results"`
		Data    []rerankItem `json:"data"`
		Output  struct {
			Results []rerankItem `json:"results"`
		} `json:"output"`
	}
	var items []rerankItem
	if json.Unmarshal(b, &r) == nil {
		switch {
		case len(r.Results) > 0:
			items = r.Results
		case len(r.Data) > 0:
			items = r.Data
		default:
			items = r.Output.Results
		}
	} else if err := json.Unmarshal(b, &items); err != nil {
		return nil, fmt.Errorf("rerank response is malformed")
	}
	out := make([]float64, n)
	seen := 0
	for _, it := range items {
		if it.Index < 0 || it.Index >= n {
			continue
		}
		switch {
		case it.RelevanceScore != nil:
			out[it.Index] = *it.RelevanceScore
		case it.Score != nil:
			out[it.Index] = *it.Score
		default:
			continue
		}
		seen++
	}
	if seen != n {
		return nil, fmt.Errorf("rerank returned %d scores for %d documents", seen, n)
	}
	return out, nil
}
