// Package storekv keeps a kvstore.Store in a framework store (SQLite,
// PostgreSQL, MySQL: table kernel_store), partitioned by scope — the
// long-term store next to the threads (storesaver) and the runtime's
// tables.
//
//	st, _ := postgres.Open(ctx, dsn)
//	r, _ := g.Compile(kernel.WithStore(storekv.New(st, "tenant-a", nil)))
//
// Search narrows in the database (filters on top-level fields, expiry,
// paging when there is no query and the filter is scalar, the query's
// words for keyword ranking, the nearest vectors on PostgreSQL+pgvector)
// and ranks the candidates in process; without pgvector semantic search
// (vectors stored as JSON) ranks every item matching the prefix and
// filter: fine for per-user or per-agent namespaces, not for millions of
// items under one prefix.
package storekv

import (
	"context"
	"encoding/json"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Store is a kvstore.Store over a framework store.
type Store struct {
	st    store.Store
	scope string
	index *kvstore.Index
	ttl   kvstore.TTLConfig
}

var (
	_ kvstore.Store   = (*Store)(nil)
	_ kvstore.Sweeper = (*Store)(nil)
)

// New returns the store for scope; index (nil = keyword ranking only)
// enables semantic Search; kvstore.WithTTL sets item lifetimes.
func New(st store.Store, scope string, index *kvstore.Index, opts ...kvstore.Option) *Store {
	return &Store{st: st, scope: scope, index: index, ttl: kvstore.OptionsOf(opts...).TTL}
}

func join(ns []string) string { return strings.Join(ns, "/") }

func (s *Store) Put(ctx context.Context, namespace []string, key string, value any, opts ...kvstore.PutOption) error {
	if err := kvstore.Validate(namespace, key); err != nil {
		return err
	}
	raw, err := kvstore.EncodeValue(value)
	if err != nil {
		return err
	}
	var fields []string
	if s.index != nil {
		fields = s.index.Fields
	}
	text := kvstore.IndexText(raw, fields, opts...)
	vec := json.RawMessage("null")
	if s.index != nil && s.index.Embed != nil && text != "" {
		out, err := s.index.Embed.Embed(ctx, []string{text})
		if err != nil {
			return err
		}
		if len(out) == 1 {
			if vec, err = json.Marshal(out[0]); err != nil {
				return err
			}
		}
	}
	now := time.Now().UTC()
	rec := &store.KVRecord{Scope: s.scope, Namespace: join(namespace), Key: key,
		Value: raw, IndexText: text, Vector: vec, CreatedAt: now, UpdatedAt: now, TTL: s.ttl.ItemTTL(opts...)}
	if rec.TTL > 0 {
		rec.ExpiresAt = now.Add(rec.TTL)
	}
	return s.st.Transact(ctx, func(tx store.Tx) error { return tx.Kernel().KVPut(ctx, rec) })
}

func item(r store.KVRecord) kvstore.Item {
	return kvstore.Item{Namespace: strings.Split(r.Namespace, "/"), Key: r.Key, Value: r.Value, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt, ExpiresAt: r.ExpiresAt}
}

// refresh pushes a read item's expiry (RefreshOnRead) in tx.
func (s *Store) refresh(ctx context.Context, tx store.Tx, r *store.KVRecord, now time.Time) error {
	if !s.ttl.RefreshOnRead || r.TTL <= 0 {
		return nil
	}
	r.ExpiresAt = now.Add(r.TTL)
	return tx.Kernel().KVTouch(ctx, s.scope, r.Namespace, r.Key, r.ExpiresAt)
}

func (s *Store) Get(ctx context.Context, namespace []string, key string) (kvstore.Item, error) {
	var r store.KVRecord
	now := time.Now().UTC()
	err := s.st.Transact(ctx, func(tx store.Tx) (err error) {
		if r, err = tx.Kernel().KVGet(ctx, s.scope, join(namespace), key); err != nil {
			return err
		}
		if item(r).Expired(now) {
			return schema.Errorf(schema.CodeNotFound, "kernel store item expired")
		}
		return s.refresh(ctx, tx, &r, now)
	})
	if schema.CodeOf(err) == schema.CodeNotFound {
		return kvstore.Item{}, kvstore.ErrNotFound
	}
	if err != nil {
		return kvstore.Item{}, err
	}
	return item(r), nil
}

// Sweep implements kvstore.Sweeper.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	var n int64
	err := s.st.Transact(ctx, func(tx store.Tx) (err error) {
		n, err = tx.Kernel().KVSweep(ctx, s.scope, time.Now().UTC())
		return err
	})
	return int(n), err
}

func (s *Store) Delete(ctx context.Context, namespace []string, key string) error {
	return s.st.Transact(ctx, func(tx store.Tx) error { return tx.Kernel().KVDelete(ctx, s.scope, join(namespace), key) })
}

func (s *Store) list(ctx context.Context, prefix []string, lq store.KVListQuery) (recs []store.KVRecord, err error) {
	err = s.st.Transact(ctx, func(tx store.Tx) error {
		recs, err = tx.Kernel().KVList(ctx, s.scope, join(prefix), lq)
		return err
	})
	return recs, err
}

func (s *Store) Search(ctx context.Context, q kvstore.Query) ([]kvstore.Item, error) {
	var embed kvstore.Embedder
	if s.index != nil {
		embed = s.index.Embed
	}
	now := time.Now().UTC()
	lq := store.KVListQuery{NoVectors: q.Query == "" || embed == nil, AliveAt: now}
	exact := true
	if len(q.Filter) > 0 {
		lq.Filter = map[string]json.RawMessage{}
		for k, v := range q.Filter {
			raw, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			lq.Filter[k] = raw
		}
		exact = store.KVFilterExact(lq.Filter)
	}
	switch {
	case q.Query == "" && exact:
		// plain listing (scalar filters compared exactly in SQL): the
		// database pages, newest first
		lq.Limit, lq.Offset = q.Limit, q.Offset
		if lq.Limit <= 0 {
			lq.Limit = 10
		}
		q.Offset = 0
	case q.Query != "" && embed == nil:
		// keyword ranking scores only items containing a query word
		lq.Words = pushdownWords(q.Query)
	case q.Query != "" && exact:
		// semantic: stores with vector search return the nearest items
		// matching the filter only (others every candidate); ranking
		// stays in process, on the query vector computed once
		out, err := embed.Embed(ctx, []string{q.Query})
		if err != nil {
			return nil, err
		}
		if len(out) == 1 {
			limit := q.Limit
			if limit <= 0 {
				limit = 10
			}
			lq.Near, lq.Limit = out[0], max((q.Offset+limit)*4, 50)
			embed = fixedEmbedder(out[0])
		}
	}
	recs, err := s.list(ctx, q.Prefix, lq)
	if err != nil {
		return nil, err
	}
	items := make([]kvstore.Item, len(recs))
	texts := make([]string, len(recs))
	vecs := make([][]float32, len(recs))
	for i, r := range recs {
		items[i], texts[i] = item(r), r.IndexText
		_ = json.Unmarshal(r.Vector, &vecs[i])
	}
	out, err := kvstore.Page(ctx, q, items, texts, vecs, embed)
	if err != nil || !s.ttl.RefreshOnRead || len(out) == 0 {
		return out, err
	}
	ttls := map[string]store.KVRecord{}
	for _, r := range recs {
		if r.TTL > 0 {
			ttls[r.Namespace+"\x00"+r.Key] = r
		}
	}
	err = s.st.Transact(ctx, func(tx store.Tx) error {
		for i := range out {
			r, ok := ttls[join(out[i].Namespace)+"\x00"+out[i].Key]
			if !ok {
				continue
			}
			if err := s.refresh(ctx, tx, &r, now); err != nil {
				return err
			}
			out[i].ExpiresAt = r.ExpiresAt
		}
		return nil
	})
	return out, err
}

// pushdownWords are the query's words when the database's lower() agrees
// with Go's on them (ASCII or caseless letters), else none (no narrowing).
func pushdownWords(query string) []string {
	words := strings.Fields(strings.ToLower(query))
	for _, w := range words {
		for _, r := range w {
			if r >= utf8.RuneSelf && unicode.ToUpper(r) != r {
				return nil
			}
		}
	}
	return words
}

func (s *Store) ListNamespaces(ctx context.Context, prefix []string, maxDepth int) ([][]string, error) {
	recs, err := s.list(ctx, prefix, store.KVListQuery{NoVectors: true, AliveAt: time.Now().UTC()})
	if err != nil {
		return nil, err
	}
	all := make([][]string, len(recs))
	for i, r := range recs {
		all[i] = strings.Split(r.Namespace, "/")
	}
	return kvstore.Namespaces(all, prefix, maxDepth), nil
}

// fixedEmbedder answers with a vector computed already.
type fixedEmbedder []float32

func (f fixedEmbedder) Embed(context.Context, []string) ([][]float32, error) {
	return [][]float32{f}, nil
}
