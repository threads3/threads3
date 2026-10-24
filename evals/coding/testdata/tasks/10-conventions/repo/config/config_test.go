package config

import (
	"errors"
	"testing"
)

func TestGet(t *testing.T) {
	tests := []struct {
		name, key, want string
		err             error
	}{
		{"found", "port", "8080", nil},
		{"missing", "host", "", ErrMissingKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Get([]string{"port = 8080"}, tt.key)
			if got != tt.want || !errors.Is(err, tt.err) {
				t.Fatalf("Get(%q) = %q, %v", tt.key, got, err)
			}
		})
	}
}
