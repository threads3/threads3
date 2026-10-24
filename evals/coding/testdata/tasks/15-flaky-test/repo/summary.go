package evaltask

import (
	"fmt"
	"strings"
)

// Summary renders word counts as "word=count" pairs separated by ", ",
// ordered by word.
func Summary(counts map[string]int) string {
	var parts []string
	for w, n := range counts {
		parts = append(parts, fmt.Sprintf("%s=%d", w, n))
	}
	return strings.Join(parts, ", ")
}
