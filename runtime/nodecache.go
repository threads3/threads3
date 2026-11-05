package runtime

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/tool"
)

// NodeCache stores cached graph node outputs (design 22 F3). Get misses
// on expired entries; implementations may be shared by instances.
type NodeCache interface {
	Get(ctx context.Context, key string) (json.RawMessage, bool)
	Put(ctx context.Context, key string, val json.RawMessage, ttl time.Duration)
}

// EventGraphNodeCached marks a node step served from the cache
// {step_key, node}.
const EventGraphNodeCached = "graph.node_cached"

// memNodeCache is the default NodeCache: an in-process LRU.
type memNodeCache struct {
	mu    sync.Mutex
	max   int
	order *list.List
	items map[string]*list.Element
	now   func() time.Time
}

type cacheEntry struct {
	key     string
	val     json.RawMessage
	expires time.Time
}

// NewMemNodeCache is the default in-process LRU NodeCache (max entries).
func NewMemNodeCache(max int) NodeCache { return newMemNodeCache(max, time.Now) }

func newMemNodeCache(max int, now func() time.Time) *memNodeCache {
	return &memNodeCache{max: max, order: list.New(), items: map[string]*list.Element{}, now: now}
}

func (c *memNodeCache) Get(_ context.Context, key string) (json.RawMessage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	en := el.Value.(*cacheEntry)
	if !c.now().Before(en.expires) {
		c.order.Remove(el)
		delete(c.items, key)
		return nil, false
	}
	c.order.MoveToFront(el)
	return en.val, true
}

func (c *memNodeCache) Put(_ context.Context, key string, val json.RawMessage, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.Remove(el)
	}
	c.items[key] = c.order.PushFront(&cacheEntry{key, val, c.now().Add(ttl)})
	for c.order.Len() > c.max {
		last := c.order.Back()
		c.order.Remove(last)
		delete(c.items, last.Value.(*cacheEntry).key)
	}
}

func (e *Engine) nodeCache() NodeCache {
	if e.cfg.NodeCache != nil {
		return e.cfg.NodeCache
	}
	return e.memCache
}

// nodeCacheKey hashes what determines a cacheable node's output: its
// configuration (without routing and policy fields), the model it uses
// and the state values it reads (all state for compute nodes). ok=false
// when the node cannot be cached (a tool with side effects).
func (e *Engine) nodeCacheKey(n graph.Node, model string, state map[string]json.RawMessage) (string, bool) {
	if !n.Kind.Cacheable() || n.CacheTTL() <= 0 {
		return "", false
	}
	var keys []string
	switch n.Kind {
	case graph.KindModel:
		keys = graph.TemplateKeys(n.Prompt)
	case graph.KindTool:
		t, ok := e.tools.Get(n.Tool)
		if !ok || t.Spec().Effect != tool.EffectReadOnly {
			return "", false
		}
		keys = graph.TemplateKeysJSON(n.Input)
	case graph.KindCompute:
		for k := range state {
			keys = append(keys, k)
		}
	}
	vals := map[string]json.RawMessage{}
	for _, k := range keys {
		root := k
		for i := 0; i < len(k); i++ {
			if k[i] == '.' {
				root = k[:i]
				break
			}
		}
		vals[root] = state[root]
	}
	cfg := n
	cfg.Next, cfg.MaxVisits, cfg.Retry, cfg.Timeout, cfg.OnError, cfg.Cache = nil, 0, nil, "", nil, nil
	names := make([]string, 0, len(vals))
	for k := range vals {
		names = append(names, k)
	}
	sort.Strings(names)
	b, _ := json.Marshal(struct {
		Model string
		Node  graph.Node
		Keys  []string
		Vals  map[string]json.RawMessage
	}{model, cfg, names, vals})
	sum := sha256.Sum256(b)
	return "node:" + hex.EncodeToString(sum[:]), true
}
