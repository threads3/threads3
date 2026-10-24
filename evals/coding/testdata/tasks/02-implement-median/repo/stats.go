package evaltask

import "errors"

// ErrEmpty is returned when an operation needs at least one value.
var ErrEmpty = errors.New("stats: empty input")

// Median returns the median of xs without modifying xs. For an even
// number of values it returns the mean of the two middle values. It
// returns ErrEmpty when xs is empty.
func Median(xs []float64) (float64, error) {
	panic("TODO")
}
