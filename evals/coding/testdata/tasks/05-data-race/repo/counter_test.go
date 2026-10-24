package evaltask

import (
	"sync"
	"testing"
)

func TestConcurrentInc(t *testing.T) {
	c := NewCounter()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Inc("k")
			}
		}()
	}
	wg.Wait()
	if got := c.Get("k"); got != 5000 {
		t.Fatalf("got %d, want 5000", got)
	}
}
