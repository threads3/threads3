package evaltask

import (
	"sync"
	"testing"
)

func TestHiddenMixedReadWrite(t *testing.T) {
	c := NewCounter()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				c.Inc("a")
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = c.Get("a")
			}
		}()
	}
	wg.Wait()
	if c.Get("a") != 4000 || c.Get("missing") != 0 {
		t.Fatal("wrong counts")
	}
}
