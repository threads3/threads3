package evaltask

import "testing"

func TestHiddenTotal(t *testing.T) {
	items := []Item{{100, 2}, {50, 1}}
	if Total(items) != 250 || Discounted(items, 10) != 225 {
		t.Fatal("behavior changed")
	}
	if Invoice("acme", items) != "acme: 2 items, total 250" {
		t.Fatalf("invoice = %q", Invoice("acme", items))
	}
}
