package evaltask

import "testing"

func TestCapacityRespected(t *testing.T) {
	c := NewLRU(2)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)
	if c.Len() != 2 {
		t.Fatalf("Len = %d", c.Len())
	}
}
