// Package elasticsearch is an Elasticsearch/OpenSearch-backed rag Indexer and Retriever.
package elasticsearch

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

const (
	Elasticsearch = "elasticsearch"
	OpenSearch    = "opensearch"
)

// Store indexes documents in one Elasticsearch or OpenSearch index.
type Store struct {
	BaseURL                    string
	Index                      string
	Dim                        int
	Flavor                     string // Elasticsearch (default) or OpenSearch
	Username, Password, APIKey string
	HTTPClient                 *http.Client
}

func (s *Store) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return http.DefaultClient
}
func (s *Store) flavor() string {
	if s.Flavor != "" {
		return s.Flavor
	}
	return Elasticsearch
}
func (s *Store) index() string { return "/" + url.PathEscape(s.Index) }

// Ensure creates the index when absent and validates vector dimensions when visible.
func (s *Store) Ensure(ctx context.Context) error {
	if s.Dim <= 0 {
		return errors.New("elastic: non-positive vector dimension")
	}
	if s.Index == "" {
		return errors.New("elastic: index required")
	}
	var existing map[string]any
	err := s.do(ctx, http.MethodGet, s.index(), nil, &existing)
	if err == nil {
		return s.validate(existing)
	}
	if !isStatus(err, http.StatusNotFound) {
		return err
	}
	vector := map[string]any{"type": "dense_vector", "dims": s.Dim, "index": true, "similarity": "cosine"}
	body := map[string]any{
		"mappings": map[string]any{"properties": map[string]any{
			"vector":         vector,
			"content":        map[string]any{"type": "text"},
			"document":       map[string]any{"type": "object", "enabled": false},
			"metadata_exact": map[string]any{"type": "keyword"},
		}},
	}
	if s.flavor() == OpenSearch {
		vector = map[string]any{"type": "knn_vector", "dimension": s.Dim, "method": map[string]any{"name": "hnsw", "space_type": "cosinesimil", "engine": "lucene"}}
		body["settings"] = map[string]any{"index.knn": true}
		body["mappings"].(map[string]any)["properties"].(map[string]any)["vector"] = vector
	}
	return s.do(ctx, http.MethodPut, s.index(), body, nil)
}

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("elastic: HTTP %d", int(e)) }
func isStatus(err error, code int) bool {
	var s statusError
	return errors.As(err, &s) && int(s) == code
}

func (s *Store) validate(existing map[string]any) error {
	idx, ok := existing[s.Index].(map[string]any)
	if !ok {
		return nil
	}
	mappings, _ := idx["mappings"].(map[string]any)
	props, _ := mappings["properties"].(map[string]any)
	vec, _ := props["vector"].(map[string]any)
	if s.flavor() == OpenSearch {
		if n, ok := vec["dimension"].(float64); ok && int(n) != s.Dim {
			return fmt.Errorf("elastic: dimension %d want %d", int(n), s.Dim)
		}
		return nil
	}
	if n, ok := vec["dims"].(float64); ok && int(n) != s.Dim {
		return fmt.Errorf("elastic: dims %d want %d", int(n), s.Dim)
	}
	return nil
}

func (s *Store) do(ctx context.Context, method, path string, body, out any) error {
	base := strings.TrimSuffix(s.BaseURL, "/")
	if base == "" {
		return errors.New("elastic: empty base URL")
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
	if s.APIKey != "" {
		req.Header.Set("authorization", "ApiKey "+s.APIKey)
	} else if s.Username != "" {
		req.SetBasicAuth(s.Username, s.Password)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if res.StatusCode/100 != 2 {
		return statusError(res.StatusCode)
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func metaToken(key string, value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:12]) + "|" + string(raw), nil
}

func exactMetadata(md map[string]any) ([]string, error) {
	out := make([]string, 0, len(md))
	for k, v := range md {
		token, err := metaToken(k, v)
		if err != nil {
			return nil, fmt.Errorf("elastic: metadata %q: %w", k, err)
		}
		out = append(out, token)
	}
	return out, nil
}

func (s *Store) source(d xrag.Document, vec []float32) (map[string]any, error) {
	metadata, err := exactMetadata(d.Metadata)
	if err != nil {
		return nil, err
	}
	return map[string]any{"vector": vec, "content": d.Content, "metadata_exact": metadata, "document": d}, nil
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("elastic: document/vector count mismatch")
	}
	if len(docs) == 0 {
		return nil
	}
	var b bytes.Buffer
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("elastic: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("elastic: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		meta, _ := json.Marshal(map[string]any{"index": map[string]any{"_index": s.Index, "_id": d.ID}})
		b.Write(meta)
		b.WriteByte('\n')
		source, err := s.source(d, vecs[i])
		if err != nil {
			return err
		}
		raw, err := json.Marshal(source)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(s.BaseURL, "/")+"/_bulk?refresh=true", &b)
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/x-ndjson")
	if s.APIKey != "" {
		req.Header.Set("authorization", "ApiKey "+s.APIKey)
	} else if s.Username != "" {
		req.SetBasicAuth(s.Username, s.Password)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if res.StatusCode/100 != 2 {
		return statusError(res.StatusCode)
	}
	var out struct {
		Errors bool `json:"errors"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	if out.Errors {
		return errors.New("elastic: bulk errors")
	}
	return nil
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	values := append([]string(nil), ids...)
	return s.do(ctx, http.MethodPost, s.index()+"/_delete_by_query?refresh=true", map[string]any{"query": map[string]any{"ids": map[string]any{"values": values}}}, nil)
}

func filterQuery(filter map[string]any) (map[string]any, error) {
	if len(filter) == 0 {
		return nil, nil
	}
	clauses := make([]any, 0, len(filter))
	for k, v := range filter {
		token, err := metaToken(k, v)
		if err != nil {
			return nil, fmt.Errorf("elastic: filter %q: %w", k, err)
		}
		clauses = append(clauses, map[string]any{"term": map[string]any{"metadata_exact": token}})
	}
	if len(clauses) == 1 {
		return clauses[0].(map[string]any), nil
	}
	return map[string]any{"bool": map[string]any{"filter": clauses}}, nil
}

// Retrieve implements rag.Retriever.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("elastic: text and hybrid queries are not supported")
	}
	if len(q.Vector) != s.Dim {
		return nil, fmt.Errorf("elastic: query vector dim %d want %d", len(q.Vector), s.Dim)
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	var body map[string]any
	if s.flavor() == OpenSearch {
		knn := map[string]any{"vector": q.Vector, "k": k}
		f, err := filterQuery(q.Filter)
		if err != nil {
			return nil, err
		}
		if f != nil {
			knn["filter"] = f
		}
		body = map[string]any{"size": k, "query": map[string]any{"knn": map[string]any{"vector": knn}}}
	} else {
		knn := map[string]any{"field": "vector", "query_vector": q.Vector, "k": k, "num_candidates": max(100, k)}
		f, err := filterQuery(q.Filter)
		if err != nil {
			return nil, err
		}
		if f != nil {
			knn["filter"] = f
		}
		body = map[string]any{"size": k, "knn": knn}
	}
	var out struct {
		Hits struct {
			Hits []struct {
				Score  float64 `json:"_score"`
				Source struct {
					Document xrag.Document `json:"document"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := s.do(ctx, http.MethodPost, s.index()+"/_search", body, &out); err != nil {
		return nil, err
	}
	hits := make([]xrag.Hit, 0, len(out.Hits.Hits))
	for _, h := range out.Hits.Hits {
		hits = append(hits, xrag.Hit{Document: h.Source.Document, Score: h.Score})
	}
	return hits, nil
}

var _ xrag.Indexer = (*Store)(nil)
var _ xrag.Retriever = (*Store)(nil)
