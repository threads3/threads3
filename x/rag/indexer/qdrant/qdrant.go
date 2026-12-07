// Package qdrant is a Qdrant-backed rag Indexer and Retriever using the REST API.
package qdrant

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Store indexes documents in one Qdrant collection.
type Store struct {
	BaseURL    string
	Collection string
	Dim        int
	APIKey     string
	HTTPClient *http.Client
}

func (s *Store) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return http.DefaultClient
}

func pointID(id string) string {
	sum := sha256.Sum256([]byte(id))
	b := sum[:16]
	b[6] = (b[6] & 0x0f) | 0x50
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]), hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]), hex.EncodeToString(b[10:16]))
}

// Ensure creates the collection when absent.
func (s *Store) Ensure(ctx context.Context) error {
	if s.Dim <= 0 {
		return errors.New("qdrant: non-positive vector dimension")
	}
	path := "/collections/" + url.PathEscape(s.Collection)
	var existing struct {
		Result struct {
			Config struct {
				Params struct {
					Vectors struct {
						Size     int    `json:"size"`
						Distance string `json:"distance"`
					} `json:"vectors"`
				} `json:"params"`
			} `json:"config"`
		} `json:"result"`
	}
	err := s.do(ctx, http.MethodGet, path, nil, &existing)
	if err == nil {
		if existing.Result.Config.Params.Vectors.Size != s.Dim {
			return fmt.Errorf("qdrant: collection %s dimension %d, want %d", s.Collection, existing.Result.Config.Params.Vectors.Size, s.Dim)
		}
		if d := existing.Result.Config.Params.Vectors.Distance; d != "" && !strings.EqualFold(d, "cosine") {
			return fmt.Errorf("qdrant: collection %s distance %s, want Cosine", s.Collection, d)
		}
		return nil
	}
	var status *httpStatusError
	if !errors.As(err, &status) || status.status != http.StatusNotFound {
		return err
	}
	body := map[string]any{"vectors": map[string]any{"size": s.Dim, "distance": "Cosine"}}
	return s.do(ctx, http.MethodPut, path, body, nil)
}

type httpStatusError struct{ status int }

func (e *httpStatusError) Error() string { return fmt.Sprintf("qdrant: HTTP %d", e.status) }

func (s *Store) do(ctx context.Context, method, path string, body, out any) error {
	base := strings.TrimSuffix(s.BaseURL, "/")
	if base == "" {
		return errors.New("qdrant: empty base URL")
	}
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if s.APIKey != "" {
		req.Header.Set("api-key", s.APIKey)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return &httpStatusError{status: res.StatusCode}
	}
	if out != nil && len(data) != 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

type storedPayload struct {
	Document xrag.Document `json:"document"`
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("qdrant: document/vector count mismatch")
	}
	points := make([]map[string]any, 0, len(docs))
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("qdrant: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("qdrant: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		payload, err := json.Marshal(storedPayload{Document: d})
		if err != nil {
			return fmt.Errorf("qdrant: document %s metadata: %w", d.ID, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(payload, &decoded); err != nil {
			return err
		}
		decoded["metadata"] = d.Metadata
		points = append(points, map[string]any{"id": pointID(d.ID), "vector": vecs[i], "payload": decoded})
	}
	return s.do(ctx, http.MethodPut, "/collections/"+url.PathEscape(s.Collection)+"/points?wait=true", map[string]any{"points": points}, nil)
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	points := make([]string, 0, len(ids))
	for _, id := range ids {
		points = append(points, pointID(id))
	}
	return s.do(ctx, http.MethodPost, "/collections/"+url.PathEscape(s.Collection)+"/points/delete?wait=true", map[string]any{"points": points}, nil)
}

type searchResponse struct {
	Result []struct {
		Score   float64         `json:"score"`
		Payload json.RawMessage `json:"payload"`
	} `json:"result"`
}

// Retrieve implements rag.Retriever. Text-only and hybrid lexical scoring are
// not server-side in this first adapter; use a reranker for lexical evidence.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("qdrant: text and hybrid queries are not supported")
	}
	if len(q.Vector) == 0 {
		return nil, errors.New("qdrant: vector query required")
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	body := map[string]any{"vector": q.Vector, "limit": k, "with_payload": true}
	if len(q.Filter) != 0 {
		must := make([]map[string]any, 0, len(q.Filter))
		for key, value := range q.Filter {
			must = append(must, map[string]any{"key": "metadata." + key, "match": map[string]any{"value": value}})
		}
		body["filter"] = map[string]any{"must": must}
	}
	var out searchResponse
	if err := s.do(ctx, http.MethodPost, "/collections/"+url.PathEscape(s.Collection)+"/points/search", body, &out); err != nil {
		return nil, err
	}
	hits := make([]xrag.Hit, 0, len(out.Result))
	for _, r := range out.Result {
		var payload struct {
			Document xrag.Document `json:"document"`
		}
		if err := json.Unmarshal(r.Payload, &payload); err != nil {
			return nil, err
		}
		hits = append(hits, xrag.Hit{Document: payload.Document, Score: r.Score})
	}
	return hits, nil
}

var (
	_ xrag.Indexer   = (*Store)(nil)
	_ xrag.Retriever = (*Store)(nil)
)
