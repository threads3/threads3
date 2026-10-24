// Package configdir resolves the per-user threads3 configuration
// directory: $THREADS3_CONFIG_DIR, else $XDG_CONFIG_HOME/threads3, else
// ~/.config/threads3. Tests set THREADS3_CONFIG_DIR so the real home is
// never touched.
package configdir

import (
	"os"
	"path/filepath"
)

// Dir returns the resolved configuration directory ("" when no home is
// resolvable).
func Dir() string {
	if d := os.Getenv("THREADS3_CONFIG_DIR"); d != "" {
		return d
	}
	if d := os.Getenv("XDG_CONFIG_HOME"); d != "" {
		return filepath.Join(d, "threads3")
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".config", "threads3")
}
