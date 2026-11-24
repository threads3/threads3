package storekv_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/kernel/kvstore/storekv"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

type memStore struct {
	store.Store
	mu   sync.Mutex
	rows map[string]store.KVRecord
}

func newMemStore() *memStore { return &memStore{rows: map[string]store.KVRecord{}} }

type memTx struct {
	store.Tx
	k *memKernelTx
}

func (t memTx) Kernel() store.KernelTx { return t.k }

type memKernelTx struct {
	store.KernelTx
	s *memStore
}

func (m *memStore) Transact(_ context.Context, fn func(store.Tx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return fn(memTx{k: &memKernelTx{s: m}})
}

func (m *memStore) Read(ctx context.Context, fn func(store.Tx) error) error {
	return m.Transact(ctx, fn)
}

func (k *memKernelTx) KVPut(_ context.Context, rec *store.KVRecord) error {
	k.s.rows[rec.Scope+"\x00"+rec.Namespace+"\x00"+rec.Key] = *rec
	return nil
}

func (k *memKernelTx) KVGet(_ context.Context, scope, ns, key string) (store.KVRecord, error) {
	r, ok := k.s.rows[scope+"\x00"+ns+"\x00"+key]
	if !ok {
		return store.KVRecord{}, schema.Errorf(schema.CodeNotFound, "not found")
	}
	return r, nil
}

func (k *memKernelTx) KVDelete(_ context.Context, scope, ns, key string) error {
	delete(k.s.rows, scope+"\x00"+ns+"\x00"+key)
	return nil
}

func (k *memKernelTx) KVTouch(_ context.Context, scope, ns, key string, exp time.Time) error {
	id := scope + "\x00" + ns + "\x00" + key
	if r, ok := k.s.rows[id]; ok {
		r.ExpiresAt = exp
		k.s.rows[id] = r
	}
	return nil
}

func (k *memKernelTx) KVSweep(_ context.Context, scope string, before time.Time) (int64, error) {
	var n int64
	for id, r := range k.s.rows {
		if r.Scope == scope && !r.ExpiresAt.IsZero() && !r.ExpiresAt.After(before) {
			delete(k.s.rows, id)
			n++
		}
	}
	return n, nil
}

func (k *memKernelTx) KVList(_ context.Context, scope, prefix string, q store.KVListQuery) ([]store.KVRecord, error) {
	var out []store.KVRecord
	for _, r := range k.s.rows {
		if r.Scope != scope {
			continue
		}
		if prefix != "" && r.Namespace != prefix && !strings.HasPrefix(r.Namespace, prefix+"/") {
			continue
		}
		if !q.AliveAt.IsZero() && !r.ExpiresAt.IsZero() && !r.ExpiresAt.After(q.AliveAt) {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

func (k *memKernelTx) KVNamespaces(_ context.Context, scope, prefix string) ([]string, error) {
	seen := map[string]bool{}
	var out []string
	for _, r := range k.s.rows {
		if r.Scope != scope {
			continue
		}
		if prefix != "" && r.Namespace != prefix && !strings.HasPrefix(r.Namespace, prefix+"/") {
			continue
		}
		if !seen[r.Namespace] {
			seen[r.Namespace] = true
			out = append(out, r.Namespace)
		}
	}
	return out, nil
}

func TestStoreKVCRUDAndTTL(t *testing.T) {
	ctx := context.Background()
	s := storekv.New(newMemStore(), "tenant", nil, kvstore.WithTTL(kvstore.TTLConfig{
		Default:       time.Hour,
		RefreshOnRead: true,
	}))

	if err := s.Put(ctx, []string{"docs", "go"}, "k1", map[string]any{"text": "goroutines and channels"}); err != nil {
		t.Fatal(err)
	}
	it, err := s.Get(ctx, []string{"docs", "go"}, "k1")
	if err != nil || it.Key != "k1" || it.ExpiresAt.IsZero() {
		t.Fatalf("Get: %+v %v", it, err)
	}
	hits, err := s.Search(ctx, kvstore.Query{Prefix: []string{"docs"}, Query: "channels", Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].Key != "k1" {
		t.Fatalf("Search: %+v %v", hits, err)
	}
	nss, err := s.ListNamespaces(ctx, []string{"docs"}, 0)
	if err != nil || len(nss) != 1 {
		t.Fatalf("ListNamespaces: %+v %v", nss, err)
	}
	if err := s.Put(ctx, []string{"tmp"}, "exp", map[string]any{"x": 1}, kvstore.TTL(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if _, err := s.Get(ctx, []string{"tmp"}, "exp"); err != kvstore.ErrNotFound {
		t.Fatalf("expired Get: %v, want ErrNotFound", err)
	}
	if n, err := s.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("Sweep: %d %v", n, err)
	}
	if err := s.Delete(ctx, []string{"docs", "go"}, "k1"); err != nil {
		t.Fatal(err)
	}
}
