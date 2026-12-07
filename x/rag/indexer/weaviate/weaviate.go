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

func metadataType(v any) (string, bool) {
	switch v.(type) {
	case string:
		return "text", true
	case bool:
		return "boolean", true
	case int, int64, int32:
		return "int", true
	case float64, float32:
		return "number", true
	}
	return "", false
}

func (s *Store) ensureMetadataProperties(ctx context.Context, docs []xrag.Document) error {
	var schema struct {
		Properties []struct {
			Name         string   `json:"name"`
			DataType     []string `json:"dataType"`
			Tokenization string   `json:"tokenization"`
		} `json:"properties"`
	}
	if err := s.do(ctx, http.MethodGet, "/v1/schema/"+url.PathEscape(s.class()), nil, &schema); err != nil {
		return err
	}
	existing := map[string]struct {
		dataType     string
		tokenization string
	}{}
	for _, p := range schema.Properties {
		dt := ""
		if len(p.DataType) > 0 {
			dt = p.DataType[0]
		}
		existing[p.Name] = struct {
			dataType     string
			tokenization string
		}{dt, p.Tokenization}
	}
	needed := map[string]string{}
	for _, d := range docs {
		for k, v := range d.Metadata {
			name := propName(k)
			if name == "document_json" {
				continue
			}
			dt, ok := metadataType(v)
			if ok {
				needed[name] = dt
			}
		}
	}
	for name, dt := range needed {
		if old, ok := existing[name]; ok {
			compatible := old.dataType == dt || dt == "int" && old.dataType == "number"
			if !compatible || dt == "text" && old.tokenization != "field" {
				return fmt.Errorf("weaviate: metadata property %s has incompatible schema type %s/%s", name, old.dataType, old.tokenization)
			}
			continue
		}
		schemaType := dt
		if schemaType == "int" {
			schemaType = "number"
		}
		body := map[string]any{"name": name, "dataType": []string{schemaType}}
		if dt == "text" {
			body["tokenization"] = "field"
		}
		if err := s.do(ctx, http.MethodPost, "/v1/schema/"+url.PathEscape(s.class())+"/properties", body, nil); err != nil {
			return err
		}
	}
	return nil
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("weaviate: document/vector count mismatch")
	}
	if err := s.ensureMetadataProperties(ctx, docs); err != nil {
		return err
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
	out := b.String()
	if out[0] >= 'A' && out[0] <= 'Z' {
		out = string(out[0]+'a'-'A') + out[1:]
	}
	return out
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

func whereGraphQL(filter map[string]any) (string, error) {
	if len(filter) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(filter))
	for k, v := range filter {
		path, _ := json.Marshal([]string{propName(k)})
		var value string
		switch x := v.(type) {
		case string:
			raw, _ := json.Marshal(x)
			value = "valueText:" + string(raw)
		case bool:
			if x {
				value = "valueBoolean:true"
			} else {
				value = "valueBoolean:false"
			}
		case int:
			value = fmt.Sprintf("valueNumber:%d", x)
		case int64:
			value = fmt.Sprintf("valueNumber:%d", x)
		case float64:
			value = fmt.Sprintf("valueNumber:%g", x)
		case float32:
			value = fmt.Sprintf("valueNumber:%g", x)
		default:
			return "", fmt.Errorf("weaviate: unsupported filter value for %q", k)
		}
		parts = append(parts, "{path:"+string(path)+",operator:Equal,"+value+"}")
	}
	if len(parts) == 1 {
		return ",where:" + parts[0], nil
	}
	return ",where:{operator:And,operands:[" + strings.Join(parts, ",") + "]}", nil
}

// Retrieve implements rag.Retriever. Primitive metadata equality filters are pushed
// into GraphQL where clauses.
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
	where, err := whereGraphQL(q.Filter)
	if err != nil {
		return nil, err
	}
	vec, _ := json.Marshal(q.Vector)
	query := fmt.Sprintf(`{Get{%s(nearVector:{vector:%s},limit:%d%s){document_json _additional{distance id}}}}`, s.class(), string(vec), k, where)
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
		hits = append(hits, xrag.Hit{Document: d, Score: 1 - row.Additional.Distance})
		if len(hits) == k {
			break
		}
	}
	return hits, nil
}

var _ xrag.Indexer = (*Store)(nil)
var _ xrag.Retriever = (*Store)(nil)
