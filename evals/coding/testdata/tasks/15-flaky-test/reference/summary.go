package evaltask

import (
	"fmt"
	"sort"
	"strings"
)

// Summary renders word counts as "word=count" pairs separated by ", ",
// ordered by word.
func Summary(counts map[string]int) string {
	words := make([]string, 0, len(counts))
	for w := range counts {
		words = append(words, w)
	}
	sort.Strings(words)
	parts := make([]string, len(words))
	for i, w := range words {
		parts[i] = fmt.Sprintf("%s=%d", w, counts[w])
	}
	return strings.Join(parts, ", ")
}
