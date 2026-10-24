package evaltask

import (
	"errors"
	"testing"
)

func TestHiddenMedian(t *testing.T) {
	if _, err := Median(nil); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Median(nil) err = %v, want ErrEmpty", err)
	}
	cases := []struct {
		in   []float64
		want float64
	}{{[]float64{3}, 3}, {[]float64{3, 1, 2}, 2}, {[]float64{4, 1, 3, 2}, 2.5}, {[]float64{-5, 5}, 0}, {[]float64{1, 1, 1, 9}, 1}}
	for _, c := range cases {
		in := append([]float64(nil), c.in...)
		got, err := Median(in)
		if err != nil || got != c.want {
			t.Fatalf("Median(%v) = %v, %v; want %v", c.in, got, err, c.want)
		}
		for i := range in {
			if in[i] != c.in[i] {
				t.Fatalf("Median modified its input: %v -> %v", c.in, in)
			}
		}
	}
}
