// Package config reads key=value configuration.
package config

import (
	"fmt"
	"strings"

	"evaltask/internal/logx"
)

// Get returns the value for key from lines of key=value pairs.
func Get(lines []string, key string) (string, error) {
	for _, l := range lines {
		k, v, ok := strings.Cut(l, "=")
		if ok && strings.TrimSpace(k) == key {
			logx.Debugf("config: found %s", key)
			return strings.TrimSpace(v), nil
		}
	}
	return "", fmt.Errorf("config: %q: %w", key, ErrMissingKey)
}
