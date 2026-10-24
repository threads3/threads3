package evaltask

import "container/list"

// LRU is a fixed-capacity cache. When full, adding a new key evicts the
// least recently used entry. Both Get (on a hit) and Put (insert or
// update) mark the key as most recently used. The cache never holds
// more than its capacity.
type LRU struct {
	cap   int
	ll    *list.List
	items map[string]*list.Element
}

type entry struct {
	key string
	val int
}

// NewLRU returns a cache holding at most capacity entries (capacity >= 1).
func NewLRU(capacity int) *LRU {
	return &LRU{cap: capacity, ll: list.New(), items: map[string]*list.Element{}}
}

// Get returns the value for key and whether it was present.
func (c *LRU) Get(key string) (int, bool) {
	if el, ok := c.items[key]; ok {
		c.ll.MoveToFront(el)
		return el.Value.(*entry).val, true
	}
	return 0, false
}

// Put inserts or updates key.
func (c *LRU) Put(key string, val int) {
	if el, ok := c.items[key]; ok {
		el.Value.(*entry).val = val
		c.ll.MoveToFront(el)
		return
	}
	if c.ll.Len() >= c.cap {
		oldest := c.ll.Back()
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(*entry).key)
	}
	c.items[key] = c.ll.PushFront(&entry{key, val})
}

// Len returns the number of entries.
func (c *LRU) Len() int { return c.ll.Len() }
