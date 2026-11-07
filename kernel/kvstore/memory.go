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
	mu    sync.RWMutex
	items map[string]*memItem // namespace "/" key
}

type memItem struct {
	item Item
	text string
	vec  []float32
}

// NewMemory returns an empty store; index (nil = keyword ranking only)
// enables semantic Search.
func NewMemory(index *Index) *Memory { return &Memory{index: index, items: map[string]*memItem{}} }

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
	m.items[k] = &memItem{item: Item{Namespace: slices.Clone(namespace), Key: key, Value: raw, CreatedAt: created, UpdatedAt: now}, text: text, vec: vec}
	return nil
}

func (m *Memory) Get(_ context.Context, namespace []string, key string) (Item, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	it, ok := m.items[memKey(namespace, key)]
	if !ok {
		return Item{}, ErrNotFound
	}
	return it.item, nil
}

func (m *Memory) Delete(_ context.Context, namespace []string, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, memKey(namespace, key))
	return nil
}

func (m *Memory) Search(ctx context.Context, q Query) ([]Item, error) {
	m.mu.RLock()
	items := make([]Item, 0, len(m.items))
	texts := make([]string, 0, len(m.items))
	vecs := make([][]float32, 0, len(m.items))
	for _, it := range m.items {
		items = append(items, it.item)
		texts = append(texts, it.text)
		vecs = append(vecs, it.vec)
	}
	m.mu.RUnlock()
	var embed Embedder
	if m.index != nil {
		embed = m.index.Embed
	}
	return Page(ctx, q, items, texts, vecs, embed)
}

func (m *Memory) ListNamespaces(_ context.Context, prefix []string, maxDepth int) ([][]string, error) {
	m.mu.RLock()
	all := make([][]string, 0, len(m.items))
	for _, it := range m.items {
		all = append(all, it.item.Namespace)
	}
	m.mu.RUnlock()
	return Namespaces(all, prefix, maxDepth), nil
}
