package evaltask

// Discounted applies a percentage discount to the order total.
func Discounted(items []Item, pct int) int {
	return Total(items) * (100 - pct) / 100
}
