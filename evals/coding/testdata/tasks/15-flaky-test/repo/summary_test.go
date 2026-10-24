package evaltask

import "testing"

func TestSummary(t *testing.T) {
	got := Summary(map[string]int{"pear": 1, "apple": 3, "fig": 2})
	if got != "apple=3, fig=2, pear=1" {
		t.Fatalf("got %q", got)
	}
}
