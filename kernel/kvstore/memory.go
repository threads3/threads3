package kvstore

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"
)

// Memory is an in-process Store (tests, single-process apps).
type Memory struct {
	index *Index
	ttl   TTLConfig
	mu    sync.RWMutex
	items map[string]*memItem // namespace "/" key
}

type memItem struct {
	item Item
	text string
	vec  []float32
	ttl  time.Duration
}

// NewMemory returns an empty store; index (nil = keyword ranking only)
// enables semantic Search; WithTTL sets item lifetimes.
func NewMemory(index *Index, opts ...Option) *Memory {
	return &Memory{index: index, ttl: OptionsOf(opts...).TTL, items: map[string]*memItem{}}
}

func memKey(ns []string, key string) string { return strings.Join(ns, "/") + "\x00" + key }

func (m *Memory) Put(ctx context.Context, namespace []string, key string, value any, opts ...PutOption) error {
	if err := Validate(namespace, key); err != nil {
		return err
	}
	raw, err := EncodeValue(value)
	if err != nil {
		return err
	}
	var fields []string
	if m.index != nil {
		fields = m.index.Fields
	}
	text := IndexText(raw, fields, opts...)
	var vec []float32
	if m.index != nil && m.index.Embed != nil && text != "" {
		out, err := m.index.Embed.Embed(ctx, []string{text})
		if err != nil {
			return err
		}
		if len(out) == 1 {
			vec = out[0]
		}
	}
	now := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	k := memKey(namespace, key)
	created := now
	if old, ok := m.items[k]; ok {
		created = old.item.CreatedAt
	}
	ttl := m.ttl.ItemTTL(opts...)
	it := Item{Namespace: slices.Clone(namespace), Key: key, Value: raw, CreatedAt: created, UpdatedAt: now}
	if ttl > 0 {
		it.ExpiresAt = now.Add(ttl)
	}
	m.items[k] = &memItem{item: it, text: text, vec: vec, ttl: ttl}
	return nil
}

// touch refreshes the expiry of a returned item (RefreshOnRead); the
// caller holds the write lock.
func (m *Memory) touch(it *memItem, now time.Time) {
	if m.ttl.RefreshOnRead && it.ttl > 0 {
		it.item.ExpiresAt = now.Add(it.ttl)
	}
}

func (m *Memory) Get(_ context.Context, namespace []string, key string) (Item, error) {
	now := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[memKey(namespace, key)]
	if !ok || it.item.Expired(now) {
		return Item{}, ErrNotFound
	}
	m.touch(it, now)
	return it.item, nil
}

// Sweep implements Sweeper.
func (m *Memory) Sweep(context.Context) (int, error) {
	now := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for k, it := range m.items {
		if it.item.Expired(now) {
			delete(m.items, k)
			n++
		}
	}
	return n, nil
}

func (m *Memory) Delete(_ context.Context, namespace []string, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, memKey(namespace, key))
	return nil
}

func (m *Memory) Search(ctx context.Context, q Query) ([]Item, error) {
	now := time.Now().UTC()
	m.mu.RLock()
	items := make([]Item, 0, len(m.items))
	texts := make([]string, 0, len(m.items))
	vecs := make([][]float32, 0, len(m.items))
	for _, it := range m.items {
		if it.item.Expired(now) {
			continue
		}
		items = append(items, it.item)
		texts = append(texts, it.text)
		vecs = append(vecs, it.vec)
	}
	m.mu.RUnlock()
	var embed Embedder
	if m.index != nil {
		embed = m.index.Embed
	}
	out, err := Page(ctx, q, items, texts, vecs, embed)
	if err != nil || !m.ttl.RefreshOnRead {
		return out, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range out {
		if it, ok := m.items[memKey(out[i].Namespace, out[i].Key)]; ok {
			m.touch(it, now)
			out[i].ExpiresAt = it.item.ExpiresAt
		}
	}
	return out, nil
}

func (m *Memory) ListNamespaces(_ context.Context, prefix []string, maxDepth int) ([][]string, error) {
	now := time.Now().UTC()
	m.mu.RLock()
	all := make([][]string, 0, len(m.items))
	for _, it := range m.items {
		if !it.item.Expired(now) {
			all = append(all, it.item.Namespace)
		}
	}
	m.mu.RUnlock()
	return Namespaces(all, prefix, maxDepth), nil
}
