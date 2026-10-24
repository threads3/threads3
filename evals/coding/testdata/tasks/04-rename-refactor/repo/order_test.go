package evaltask

import "testing"

func TestCalcTotal(t *testing.T) {
	if got := calcTotal([]Item{{100, 2}, {50, 1}}); got != 250 {
		t.Fatalf("got %d", got)
	}
}
