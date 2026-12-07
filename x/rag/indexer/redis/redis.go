// Package redis is a Redis vector-set-backed rag Indexer and Retriever.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	redisv9 "github.com/redis/go-redis/v9"
	xrag "github.com/threads3/threads3/x/rag"
)

// Store indexes documents in one Redis vector set (Redis 8+).
type Store struct {
	Client  *redisv9.Client
	Options *redisv9.Options
	Key     string
	Dim     int
}

func (s *Store) client() (*redisv9.Client, error) {
	if s.Client != nil {
		return s.Client, nil
	}
	if s.Options == nil {
		return nil, errors.New("redis: client or options required")
	}
	return redisv9.NewClient(s.Options), nil
}

// Ensure validates configuration; vector sets are created lazily by VADD.
func (s *Store) Ensure(context.Context) error {
	if s.Dim <= 0 {
		return errors.New("redis: non-positive vector dimension")
	}
	if s.Key == "" {
		return errors.New("redis: key required")
	}
	_, err := s.client()
	return err
}

func attrDocument(d xrag.Document) map[string]any {
	attrs := map[string]any{"_threads3_document": d}
	for k, v := range d.Metadata {
		if k != "_threads3_document" {
			attrs[k] = v
		}
	}
	return attrs
}

// Upsert implements rag.Indexer.
func (s *Store) Upsert(ctx context.Context, docs []xrag.Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("redis: document/vector count mismatch")
	}
	c, err := s.client()
	if err != nil {
		return err
	}
	for i, d := range docs {
		if d.ID == "" {
			return errors.New("redis: document without id")
		}
		if len(vecs[i]) != s.Dim {
			return fmt.Errorf("redis: vector dim %d want %d", len(vecs[i]), s.Dim)
		}
		args := []any{"VADD", s.Key, "VALUES", len(vecs[i])}
		for _, v := range vecs[i] {
			args = append(args, strconv.FormatFloat(float64(v), 'f', -1, 32))
		}
		attrs, err := json.Marshal(attrDocument(d))
		if err != nil {
			return err
		}
		args = append(args, d.ID, "SETATTR", string(attrs))
		if err := c.Do(ctx, args...).Err(); err != nil {
			return err
		}
	}
	return nil
}

// Delete implements rag.Indexer.
func (s *Store) Delete(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	c, err := s.client()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := c.Do(ctx, "VREM", s.Key, id).Err(); err != nil {
			return err
		}
	}
	return nil
}

func literal(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return strconv.Quote(x), true
	case bool:
		if x {
			return "1", true
		}
		return "0", true
	case int:
		return strconv.Itoa(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), true
	}
	return "", false
}

func filterExpr(filter map[string]any) (string, error) {
	if len(filter) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(filter))
	for k, v := range filter {
		if strings.ContainsAny(k, " .'\"\\") {
			return "", fmt.Errorf("redis: unsupported filter key %q", k)
		}
		lit, ok := literal(v)
		if !ok {
			return "", fmt.Errorf("redis: unsupported filter value for %q", k)
		}
		parts = append(parts, "."+k+" == "+lit)
	}
	return strings.Join(parts, " and "), nil
}

// Retrieve implements rag.Retriever.
func (s *Store) Retrieve(ctx context.Context, q xrag.Query) ([]xrag.Hit, error) {
	if q.Text != "" || q.Hybrid {
		return nil, errors.New("redis: text and hybrid queries are not supported")
	}
	if len(q.Vector) != s.Dim {
		return nil, fmt.Errorf("redis: query vector dim %d want %d", len(q.Vector), s.Dim)
	}
	c, err := s.client()
	if err != nil {
		return nil, err
	}
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	args := []any{"VSIM", s.Key, "VALUES", len(q.Vector)}
	for _, v := range q.Vector {
		args = append(args, strconv.FormatFloat(float64(v), 'f', -1, 32))
	}
	args = append(args, "WITHSCORES", "WITHATTRIBS", "COUNT", k)
	if f, err := filterExpr(q.Filter); err != nil {
		return nil, err
	} else if f != "" {
		args = append(args, "FILTER", f)
	}
	raw, err := c.Do(ctx, args...).Result()
	if err != nil {
		return nil, err
	}
	hits := make([]xrag.Hit, 0)
	add := func(id string, scorev, attrv any) {
		score, _ := strconv.ParseFloat(fmt.Sprint(scorev), 64)
		var attrs struct {
			Document xrag.Document `json:"_threads3_document"`
		}
		if raw, ok := attrv.(string); ok {
			_ = json.Unmarshal([]byte(raw), &attrs)
		}
		if attrs.Document.ID == "" {
			attrs.Document.ID = id
		}
		hits = append(hits, xrag.Hit{Document: attrs.Document, Score: score})
	}
	switch vals := raw.(type) {
	case []any:
		for i := 0; i+2 < len(vals); i += 3 {
			if id, ok := vals[i].(string); ok {
				add(id, vals[i+1], vals[i+2])
			}
		}
	case map[any]any:
		for idv, pairv := range vals {
			id, ok := idv.(string)
			if !ok {
				continue
			}
			pair, _ := pairv.([]any)
			if len(pair) >= 2 {
				add(id, pair[0], pair[1])
			}
		}
	default:
		return nil, fmt.Errorf("redis: unexpected VSIM reply %T", raw)
	}
	sort.SliceStable(hits, func(i, j int) bool { return hits[i].Score > hits[j].Score })
	return hits, nil
}

var _ xrag.Indexer = (*Store)(nil)
var _ xrag.Retriever = (*Store)(nil)
