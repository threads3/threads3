package config

import (
	"errors"
	"testing"
)

func TestParsePort(t *testing.T) {
	tests := []struct {
		in   string
		want int
		err  error
	}{{"80", 80, nil}, {" 1 ", 1, nil}, {"0", 0, ErrInvalidPort}, {"abc", 0, ErrInvalidPort}}
	for _, tt := range tests {
		got, err := ParsePort(tt.in)
		if got != tt.want || !errors.Is(err, tt.err) {
			t.Fatalf("ParsePort(%q) = %d, %v", tt.in, got, err)
		}
	}
}
