package evaltask

import "testing"

func TestUpdateMarksRecent(t *testing.T) {
	c := NewLRU(3)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)
	c.Put("a", 10) // a is now most recent
	c.Put("d", 4)  // must evict b
	c.Put("e", 5)  // must evict c
	if _, ok := c.Get("a"); !ok {
		t.Fatal("a was evicted although it was updated recently")
	}
}
