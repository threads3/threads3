// Package milvus is a Milvus-backed rag Indexer and Retriever using the v2 REST API.
package milvus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
)

// Store indexes documents in one Milvus collection through a v2 REST endpoint.
type Store struct {
	BaseURL    string
	Token      string
	DB         string // default default
	Collection string
	Dim        int
	HTTPClient *http.Client
}

func (s *Store) db() string {
	if s.DB == "" {
		return "default"
	}
	return s.DB
}
func (s *Store) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return http.DefaultClient
}

type response struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

func (s *Store) do(ctx context.Context, path string, body any, out any) error {
	if strings.TrimSpace(s.BaseURL) == "" {
		return errors.New("milvus: empty base URL")
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(s.BaseURL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.Token != "" {
		req.Header.Set("Authorization", "Bearer "+s.Token)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("milvus: %s: status %d", path, res.StatusCode)
	}
	var wr response
	if err := json.Unmarshal(data, &wr); err != nil {
		return err
	}
	if wr.Code != 0 {
		return fmt.Errorf("milvus: %s: code %d: %s", path, wr.Code, wr.Message)
	}
	if out != nil && len(wr.Data) != 0 {
		return json.Unmarshal(wr.Data, out)
	}
	return nil
}

// Ensure creates a simple collection with a varchar primary key and cosine vector field.
func (s *Store) Ensure(ctx context.Context) error {
	if s.Dim <= 0 {
		return errors.New("milvus: non-positive vector dimension")
	}
	var has struct {
		Has bool `json:"has"`
	}
	if err := s.do(ctx, "/v2/vectordb/collections/has", map[string]any{"dbName": s.db(), "collectionName": s.Collection}, &has); err != nil {
		return err
	}
	if !has.Has {
		if err := s.do(ctx, "/v2/vectordb/collections/create", map[string]any{
			"dbName": s.db(), "collectionName": s.Collection, "dimension": s.Dim,
			"metricType": "COSINE", "idType": "VarChar", "primaryFieldName": "id", "vectorFieldName": "vector",
			"params": map[string]any{"max_length": "512"},
		}, nil); err != nil {
			return err
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var state struct {
			LoadState string `json:"loadState"`
		}
		if err := s.do(ctx, "/v2/vectordb/collections/get_load_state", map[string]any{"dbName": s.db(), "collectionName": s.Collection}, &state); err != nil {
			return err
		}
		if state.LoadState == "" || state.LoadState == "LoadStateLoaded" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("milvus: collection load state %s", state.LoadState)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("milvus: document/vector count mismatch")
	}
	rows := make([]map[string]any, 0, len(docs))
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("milvus: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("milvus: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		raw, err := json.Marshal(d)
		if err != nil {
			return err
		}
		rows = append(rows, map[string]any{"id": d.ID, "vector": vecs[i], "document": string(raw), "metadata": d.Metadata})
	}
	return s.do(ctx, "/v2/vectordb/entities/upsert", map[string]any{"dbName": s.db(), "collectionName": s.Collection, "data": rows}, nil)
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	quoted := make([]string, 0, len(ids))
	for _, id := range ids {
		raw, _ := json.Marshal(id)
		quoted = append(quoted, string(raw))
	}
	return s.do(ctx, "/v2/vectordb/entities/delete", map[string]any{"dbName": s.db(), "collectionName": s.Collection, "filter": "id in [" + strings.Join(quoted, ",") + "]"}, nil)
}

// Retrieve implements rag.Retriever.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("milvus: text and hybrid queries are not supported")
	}
	if len(q.Vector) == 0 {
		return nil, errors.New("milvus: vector query required")
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	filter := ""
	if len(q.Filter) != 0 {
		parts := make([]string, 0, len(q.Filter))
		for key, value := range q.Filter {
			raw, _ := json.Marshal(value)
			parts = append(parts, fmt.Sprintf("metadata[%q] == %s", key, raw))
		}
		filter = strings.Join(parts, " and ")
	}
	body := map[string]any{"dbName": s.db(), "collectionName": s.Collection, "data": [][]float32{q.Vector}, "annsField": "vector", "limit": k, "consistencyLevel": "Strong", "outputFields": []string{"id", "document"}}
	if filter != "" {
		body["filter"] = filter
	}
	var data []struct {
		ID       string  `json:"id"`
		Distance float64 `json:"distance"`
		Document string  `json:"document"`
	}
	if err := s.do(ctx, "/v2/vectordb/entities/search", body, &data); err != nil {
		return nil, err
	}
	hits := make([]xrag.Hit, 0, len(data))
	for _, row := range data {
		var d xrag.Document
		if err := json.Unmarshal([]byte(row.Document), &d); err != nil {
			return nil, err
		}
		hits = append(hits, xrag.Hit{Document: d, Score: row.Distance})
	}
	return hits, nil
}

var (
	_ xrag.Indexer   = (*Store)(nil)
	_ xrag.Retriever = (*Store)(nil)
)
