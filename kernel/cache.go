package kernel

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"sync"
	"time"
)

// CachePolicy caches a node's result (LangGraph's CachePolicy): a task
// whose key was computed before within TTL reuses that result (writes and
// routing) instead of running the node. Use it for pure, costly nodes —
// a cached node's side effects do not happen.
type CachePolicy struct {
	// TTL bounds an entry's life (0 = until evicted).
	TTL time.Duration
	// Key derives the cache key from the node's input state (nil = a hash
	// of every channel value the task sees).
	Key func(State) string
}

// WithCachePolicy caches the node's results in the graph's Cache
// (WithCache); without a Cache the policy is ignored.
func WithCachePolicy(p CachePolicy) NodeOption { return func(n *nodeSpec) { n.cache = &p } }

// Cache stores node results for CachePolicy. Implementations must be safe
// for concurrent use; a failing cache never fails the run (misses).
type Cache interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Put(ctx context.Context, key string, value []byte, ttl time.Duration) error
}

// WithCache sets the cache used by nodes with a CachePolicy.
func WithCache(c Cache) CompileOption { return func(r *Runnable) { r.cache = c } }

// MemoryCache is an in-process LRU Cache.
type MemoryCache struct {
	mu    sync.Mutex
	max   int
	ll    *list.List
	items map[string]*list.Element
}

type cacheEntry struct {
	key     string
	value   []byte
	expires time.Time // zero = never
}

// NewMemoryCache returns an LRU cache of at most max entries (≤0 = 1000).
func NewMemoryCache(max int) *MemoryCache {
	if max <= 0 {
		max = 1000
	}
	return &MemoryCache{max: max, ll: list.New(), items: map[string]*list.Element{}}
}

func (c *MemoryCache) Get(_ context.Context, key string) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false, nil
	}
	e := el.Value.(*cacheEntry)
	if !e.expires.IsZero() && time.Now().After(e.expires) {
		c.ll.Remove(el)
		delete(c.items, key)
		return nil, false, nil
	}
	c.ll.MoveToFront(el)
	return slices.Clone(e.value), true, nil
}

func (c *MemoryCache) Put(_ context.Context, key string, value []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := &cacheEntry{key: key, value: slices.Clone(value)}
	if ttl > 0 {
		e.expires = time.Now().Add(ttl)
	}
	if el, ok := c.items[key]; ok {
		el.Value = e
		c.ll.MoveToFront(el)
		return nil
	}
	c.items[key] = c.ll.PushFront(e)
	for c.ll.Len() > c.max {
		old := c.ll.Back()
		c.ll.Remove(old)
		delete(c.items, old.Value.(*cacheEntry).key)
	}
	return nil
}

// cacheKey is node + the policy's key, or a hash of the task's state.
func cacheKey(node string, p *CachePolicy, st State) string {
	if p.Key != nil {
		return node + ":" + p.Key(st)
	}
	names := make([]string, 0, len(st.values))
	for k := range st.values {
		names = append(names, k)
	}
	slices.Sort(names)
	h := sha256.New()
	for _, k := range names {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write(canonical(st.values[k].bytes()))
		h.Write([]byte{0})
	}
	return node + ":" + hex.EncodeToString(h.Sum(nil))
}

// canonical re-encodes JSON so equal values hash alike (object key order).
func canonical(raw json.RawMessage) []byte {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	out, err := json.Marshal(v)
	if err != nil {
		return raw
	}
	return out
}
