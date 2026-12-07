// Package weaviate is a Weaviate-backed rag Indexer and Retriever using REST and GraphQL.
package weaviate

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

// Store indexes documents in one Weaviate class.
type Store struct {
	BaseURL    string
	Class      string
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
func (s *Store) class() string {
	if s.Class != "" {
		return s.Class
	}
	return "Threads3Document"
}
func uuid(id string) string {
	sum := sha256.Sum256([]byte(id))
	b := sum[:16]
	b[6] = (b[6] & 15) | 0x50
	b[8] = (b[8] & 63) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(b[:4]), hex.EncodeToString(b[4:6]), hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]), hex.EncodeToString(b[10:16]))
}

// Ensure creates the class when absent.
func (s *Store) Ensure(ctx context.Context) error {
	if s.Dim <= 0 {
		return errors.New("weaviate: non-positive vector dimension")
	}
	path := "/v1/schema/" + url.PathEscape(s.class())
	var existing struct {
		VectorIndexConfig map[string]any `json:"vectorIndexConfig"`
	}
	err := s.do(ctx, http.MethodGet, path, nil, &existing)
	if err == nil {
		return nil
	}
	if !statusIs(err, http.StatusNotFound) {
		return err
	}
	body := map[string]any{"class": s.class(), "vectorizer": "none", "vectorIndexConfig": map[string]any{"distance": "cosine"}, "properties": []map[string]any{{"name": "document_json", "dataType": []string{"text"}}}}
	return s.do(ctx, http.MethodPost, "/v1/schema", body, nil)
}

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("weaviate: HTTP %d", int(e)) }
func statusIs(err error, code int) bool {
	var s statusError
	return errors.As(err, &s) && int(s) == code
}

func (s *Store) do(ctx context.Context, method, path string, body, out any) error {
	base := strings.TrimSuffix(s.BaseURL, "/")
	if base == "" {
		return errors.New("weaviate: empty base URL")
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
		req.Header.Set("authorization", "Bearer "+s.APIKey)
	}
	res, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return statusError(res.StatusCode)
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("weaviate: document/vector count mismatch")
	}
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("weaviate: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("weaviate: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		raw, err := json.Marshal(d)
		if err != nil {
			return err
		}
		props := map[string]any{"document_json": string(raw)}
		for k, v := range d.Metadata {
			key := propName(k)
			if key != "document_json" {
				switch v.(type) {
				case string, bool, float64, float32, int, int64, int32:
					props[key] = v
				}
			}
		}
		body := map[string]any{"class": s.class(), "id": uuid(d.ID), "properties": props, "vector": vecs[i]}
		path := "/v1/objects/" + url.PathEscape(s.class()) + "/" + uuid(d.ID)
		err = s.do(ctx, http.MethodPut, path, body, nil)
		if statusIs(err, http.StatusNotFound) || statusIs(err, http.StatusUnprocessableEntity) {
			err = s.do(ctx, http.MethodPost, "/v1/objects", body, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func propName(s string) string {
	var b strings.Builder
	for i, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "meta"
	}
	return b.String()
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	for _, id := range ids {
		if err := s.do(ctx, http.MethodDelete, "/v1/objects/"+url.PathEscape(s.class())+"/"+uuid(id), nil, nil); err != nil && !statusIs(err, http.StatusNotFound) {
			return err
		}
	}
	return nil
}

func gqlString(s string) string { raw, _ := json.Marshal(s); return string(raw) }

// Retrieve implements rag.Retriever. Filter is applied client-side after an
// over-fetch because arbitrary user metadata keys are schema-dependent.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("weaviate: text and hybrid queries are not supported")
	}
	if len(q.Vector) != s.Dim {
		return nil, fmt.Errorf("weaviate: query vector dim %d want %d", len(q.Vector), s.Dim)
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	fetch := k
	if len(q.Filter) > 0 && fetch < 100 {
		fetch = 100
	}
	vec, _ := json.Marshal(q.Vector)
	query := fmt.Sprintf(`{Get{%s(nearVector:{vector:%s},limit:%d){document_json _additional{distance id}}}}`, s.class(), string(vec), fetch)
	body := map[string]any{"query": query}
	var out struct {
		Data map[string]map[string][]struct {
			JSON       string `json:"document_json"`
			Additional struct {
				Distance float64 `json:"distance"`
			} `json:"_additional"`
		} `json:"data"`
		Errors []any `json:"errors"`
	}
	if err := s.do(ctx, http.MethodPost, "/v1/graphql", body, &out); err != nil {
		return nil, err
	}
	if len(out.Errors) > 0 {
		return nil, errors.New("weaviate: graphql errors")
	}
	rows := out.Data["Get"][s.class()]
	hits := make([]xrag.Hit, 0, len(rows))
	for _, row := range rows {
		var d xrag.Document
		if err := json.Unmarshal([]byte(row.JSON), &d); err != nil {
			return nil, err
		}
		if !matchFilter(d.Metadata, q.Filter) {
			continue
		}
		hits = append(hits, xrag.Hit{Document: d, Score: 1 - row.Additional.Distance})
		if len(hits) == k {
			break
		}
	}
	return hits, nil
}

func matchFilter(meta, filter map[string]any) bool {
	for k, v := range filter {
		a, ok := meta[k]
		if !ok {
			return false
		}
		aj, _ := json.Marshal(a)
		vj, _ := json.Marshal(v)
		if !bytes.Equal(aj, vj) {
			return false
		}
	}
	return true
}

var _ xrag.Indexer = (*Store)(nil)
var _ xrag.Retriever = (*Store)(nil)
