package evaltask

import "testing"

func TestHiddenLRU(t *testing.T) {
	c := NewLRU(2)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3) // evicts a
	if c.Len() != 2 {
		t.Fatalf("Len = %d, want 2 (capacity exceeded)", c.Len())
	}
	if _, ok := c.Get("a"); ok {
		t.Fatal("a should have been evicted")
	}
	c.Get("b")    // b most recent
	c.Put("d", 4) // evicts c
	if _, ok := c.Get("c"); ok {
		t.Fatal("c should have been evicted after b was read")
	}
	if v, ok := c.Get("b"); !ok || v != 2 {
		t.Fatal("b lost")
	}
	c.Put("b", 20)
	c.Put("e", 5) // evicts d
	if v, _ := c.Get("b"); v != 20 {
		t.Fatal("update lost")
	}
	if _, ok := c.Get("d"); ok {
		t.Fatal("d should have been evicted")
	}
	one := NewLRU(1)
	one.Put("x", 1)
	one.Put("y", 2)
	if one.Len() != 1 {
		t.Fatalf("capacity-1 cache holds %d", one.Len())
	}
}
