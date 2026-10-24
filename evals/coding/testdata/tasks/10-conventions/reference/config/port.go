package config

import (
	"fmt"
	"strconv"
	"strings"
)

// ParsePort parses a decimal TCP port in 1-65535.
func ParsePort(s string) (int, error) {
	t := strings.TrimSpace(s)
	for _, c := range t {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("config: port %q: %w", s, ErrInvalidPort)
		}
	}
	n, err := strconv.Atoi(t)
	if err != nil || n < 1 || n > 65535 {
		return 0, fmt.Errorf("config: port %q: %w", s, ErrInvalidPort)
	}
	return n, nil
}
