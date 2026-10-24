package evaltask

import "sync"

// Counter counts events by key. It is used from many goroutines.
type Counter struct {
	mu sync.Mutex
	m  map[string]int
}

// NewCounter returns an empty Counter.
func NewCounter() *Counter { return &Counter{m: map[string]int{}} }

// Inc increments key.
func (c *Counter) Inc(key string) { c.mu.Lock(); c.m[key]++; c.mu.Unlock() }

// Get returns the count for key.
func (c *Counter) Get(key string) int { c.mu.Lock(); defer c.mu.Unlock(); return c.m[key] }
