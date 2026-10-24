package evaltask

import (
	"errors"
	"sort"
)

// ErrEmpty is returned when an operation needs at least one value.
var ErrEmpty = errors.New("stats: empty input")

// Median returns the median of xs without modifying xs.
func Median(xs []float64) (float64, error) {
	if len(xs) == 0 {
		return 0, ErrEmpty
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2], nil
	}
	return (s[n/2-1] + s[n/2]) / 2, nil
}
