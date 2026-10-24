package evaltask

import "fmt"

// Invoice renders a one-line invoice summary.
func Invoice(customer string, items []Item) string {
	return fmt.Sprintf("%s: %d items, total %d", customer, len(items), calcTotal(items))
}
