package evaltask

// Counter counts events by key. It is used from many goroutines.
type Counter struct {
	m map[string]int
}

// NewCounter returns an empty Counter.
func NewCounter() *Counter { return &Counter{m: map[string]int{}} }

// Inc increments key.
func (c *Counter) Inc(key string) { c.m[key]++ }

// Get returns the count for key.
func (c *Counter) Get(key string) int { return c.m[key] }
