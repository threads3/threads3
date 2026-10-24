package evaltask

import "testing"

func TestHiddenSummaryStable(t *testing.T) {
	m := map[string]int{"b": 2, "a": 1, "d": 4, "c": 3, "e": 5, "f": 6, "g": 7, "h": 8}
	for i := 0; i < 200; i++ {
		if got := Summary(m); got != "a=1, b=2, c=3, d=4, e=5, f=6, g=7, h=8" {
			t.Fatalf("iteration %d: %q", i, got)
		}
	}
	if Summary(nil) != "" || Summary(map[string]int{"x": 0}) != "x=0" {
		t.Fatal("edge cases")
	}
}
