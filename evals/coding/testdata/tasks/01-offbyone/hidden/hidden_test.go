package evaltask

import "testing"

func TestHiddenSum(t *testing.T) {
	cases := []struct {
		in   []int
		want int
	}{{nil, 0}, {[]int{}, 0}, {[]int{5}, 5}, {[]int{-1, 1}, 0}, {[]int{10, 20, 30, 40}, 100}}
	for _, c := range cases {
		if got := Sum(c.in); got != c.want {
			t.Fatalf("Sum(%v) = %d, want %d", c.in, got, c.want)
		}
	}
	if Max([]int{3, 9, 2}) != 9 || Max(nil) != 0 {
		t.Fatal("Max regressed")
	}
}
