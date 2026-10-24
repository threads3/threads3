package evaltask

// Item is a line item.
type Item struct {
	Price int // cents
	Qty   int
}

// Total returns the order total in cents.
func Total(items []Item) int {
	t := 0
	for _, it := range items {
		t += it.Price * it.Qty
	}
	return t
}
