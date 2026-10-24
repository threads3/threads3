package evaltask

// Discounted applies a percentage discount to the order total.
func Discounted(items []Item, pct int) int {
	return calcTotal(items) * (100 - pct) / 100
}
