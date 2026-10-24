package evaltask

import "testing"

func TestCalcTotal(t *testing.T) {
	if got := Total([]Item{{100, 2}, {50, 1}}); got != 250 {
		t.Fatalf("got %d", got)
	}
}
