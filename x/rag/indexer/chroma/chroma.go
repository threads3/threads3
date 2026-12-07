// Package chroma is a Chroma v2-backed rag Indexer and Retriever.
package chroma

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Store indexes documents in one Chroma v2 collection.
type Store struct {
	BaseURL    string
	Tenant     string // default "default_tenant"
	Database   string // default "default_database"
	Collection string
	Dim        int
	Token      string
	HTTPClient *http.Client
	id         string
}

func (s *Store) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return http.DefaultClient
}
func (s *Store) tenant() string {
	if s.Tenant != "" {
		return s.Tenant
	}
	return "default_tenant"
}
func (s *Store) database() string {
	if s.Database != "" {
		return s.Database
	}
	return "default_database"
}
func (s *Store) prefix() string {
	return "/api/v2/tenants/" + url.PathEscape(s.tenant()) + "/databases/" + url.PathEscape(s.database()) + "/collections"
}

// Ensure creates or validates the collection.
func (s *Store) Ensure(ctx context.Context) error {
	if s.Dim <= 0 {
		return errors.New("chroma: non-positive vector dimension")
	}
	body := map[string]any{"name": s.Collection, "get_or_create": true, "metadata": map[string]any{"hnsw:space": "cosine"}}
	var out struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		Dimension *int   `json:"dimension"`
	}
	if err := s.do(ctx, http.MethodPost, s.prefix(), body, &out); err != nil {
		return err
	}
	if out.ID == "" {
		return errors.New("chroma: collection response missing id")
	}
	if out.Dimension != nil && *out.Dimension != s.Dim {
		return fmt.Errorf("chroma: collection dimension %d want %d", *out.Dimension, s.Dim)
	}
	s.id = out.ID
	return nil
}

func (s *Store) collectionID(ctx context.Context) (string, error) {
	if s.id != "" {
		return s.id, nil
	}
	if err := s.Ensure(ctx); err != nil {
		return "", err
	}
	return s.id, nil
}

func (s *Store) do(ctx context.Context, method, path string, body, out any) error {
	base := strings.TrimSuffix(s.BaseURL, "/")
	if base == "" {
		return errors.New("chroma: empty base URL")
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
		req.Header.Set("content-type", "application/json")
	}
	if s.Token != "" {
		req.Header.Set("authorization", "Bearer "+s.Token)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("chroma: HTTP %d", res.StatusCode)
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("chroma: document/vector count mismatch")
	}
	if len(docs) == 0 {
		return nil
	}
	id, err := s.collectionID(ctx)
	if err != nil {
		return err
	}
	ids := make([]string, len(docs))
	texts := make([]string, len(docs))
	metas := make([]map[string]any, len(docs))
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("chroma: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("chroma: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		ids[i] = d.ID
		texts[i] = d.Content
		metas[i] = map[string]any{}
		for k, v := range d.Metadata {
			switch v.(type) {
			case string, bool, float64, float32, int, int64, int32:
				metas[i][k] = v
			}
		}
		if d.Metadata != nil {
			if raw, err := json.Marshal(d.Metadata); err == nil {
				metas[i]["threads3_metadata_json"] = string(raw)
			}
		}
	}
	if err := s.do(ctx, http.MethodPost, s.prefix()+"/"+url.PathEscape(id)+"/delete", map[string]any{"ids": ids}, nil); err != nil {
		return err
	}
	return s.do(ctx, http.MethodPost, s.prefix()+"/"+url.PathEscape(id)+"/upsert", map[string]any{"ids": ids, "embeddings": vecs, "documents": texts, "metadatas": metas}, nil)
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	id, err := s.collectionID(ctx)
	if err != nil {
		return err
	}
	return s.do(ctx, http.MethodPost, s.prefix()+"/"+url.PathEscape(id)+"/delete", map[string]any{"ids": ids}, nil)
}

func where(filter map[string]any) map[string]any {
	if len(filter) == 0 {
		return nil
	}
	if len(filter) == 1 {
		for k, v := range filter {
			return map[string]any{k: map[string]any{"$eq": v}}
		}
	}
	clauses := make([]any, 0, len(filter))
	for k, v := range filter {
		clauses = append(clauses, map[string]any{k: map[string]any{"$eq": v}})
	}
	return map[string]any{"$and": clauses}
}

// Retrieve implements rag.Retriever. Chroma distances are cosine distances, so
// scores are normalized as 1-distance.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("chroma: text and hybrid queries are not supported")
	}
	if len(q.Vector) == 0 {
		return nil, errors.New("chroma: vector query required")
	}
	if len(q.Vector) != s.Dim {
		return nil, fmt.Errorf("chroma: query vector dim %d want %d", len(q.Vector), s.Dim)
	}
	id, err := s.collectionID(ctx)
	if err != nil {
		return nil, err
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	body := map[string]any{"query_embeddings": [][]float32{q.Vector}, "n_results": k, "include": []string{"documents", "metadatas", "distances"}}
	if w := where(q.Filter); w != nil {
		body["where"] = w
	}
	var out struct {
		IDs       [][]string         `json:"ids"`
		Documents [][]string         `json:"documents"`
		Metadatas [][]map[string]any `json:"metadatas"`
		Distances [][]float64        `json:"distances"`
	}
	if err := s.do(ctx, http.MethodPost, s.prefix()+"/"+url.PathEscape(id)+"/query", body, &out); err != nil {
		return nil, err
	}
	if len(out.IDs) == 0 {
		return nil, nil
	}
	hits := make([]xrag.Hit, 0, len(out.IDs[0]))
	for i, docid := range out.IDs[0] {
		var text string
		if len(out.Documents) > 0 && i < len(out.Documents[0]) {
			text = out.Documents[0][i]
		}
		meta := map[string]any{}
		if len(out.Metadatas) > 0 && i < len(out.Metadatas[0]) {
			if raw, ok := out.Metadatas[0][i]["threads3_metadata_json"].(string); ok {
				_ = json.Unmarshal([]byte(raw), &meta)
			} else {
				for k, v := range out.Metadatas[0][i] {
					if k != "threads3_metadata_json" {
						meta[k] = v
					}
				}
			}
		}
		score := 0.0
		if len(out.Distances) > 0 && i < len(out.Distances[0]) {
			score = 1 - out.Distances[0][i]
		}
		hits = append(hits, xrag.Hit{Document: xrag.Document{ID: docid, Content: text, Metadata: meta}, Score: score})
	}
	return hits, nil
}

var _ xrag.Indexer = (*Store)(nil)
var _ xrag.Retriever = (*Store)(nil)
