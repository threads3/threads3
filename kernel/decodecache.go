package kernel

import (
	"encoding/json"
	"sync"
	"unsafe"
)

// decodeCache keeps decoded channel values by the identity of their JSON
// bytes (state values are never modified in place, so the same backing
// array always holds the same value). A step reads a channel many times
// (every middleware, every routing function); with a cache the value is
// decoded once per change instead of once per read. Only channels with a
// clone function use it (Channel.WithClone): readers get a copy, so no
// reader can change what another sees.
type decodeCache struct {
	mu sync.Mutex
	m  map[decodeKey]decoded
}

type decodeKey struct {
	ch  string
	ptr *byte
	n   int
}

type decoded struct {
	raw json.RawMessage // keeps the bytes alive, so ptr is never reused
	val any
}

// maxCacheEntries bounds the cache (several threads may share a
// Runnable); over it the cache starts afresh.
const maxCacheEntries = 256

func newDecodeCache() *decodeCache { return &decodeCache{m: map[decodeKey]decoded{}} }

func keyOf(ch string, raw json.RawMessage) decodeKey {
	return decodeKey{ch: ch, ptr: unsafe.SliceData(raw), n: len(raw)}
}

func (c *decodeCache) get(ch string, raw json.RawMessage) (any, bool) {
	if c == nil || len(raw) == 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[keyOf(ch, raw)]
	return e.val, ok
}

func (c *decodeCache) put(ch string, raw json.RawMessage, v any) {
	if c == nil || len(raw) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) >= maxCacheEntries {
		clear(c.m)
	}
	c.m[keyOf(ch, raw)] = decoded{raw: raw, val: v}
}
