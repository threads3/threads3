//go:build !unix

package code

import "os"

// userWritableDirectory is a conservative non-Unix fallback. Windows ACLs are
// not represented faithfully by os.FileMode, but the networked read-restricted
// sandbox backends are Unix-only today; this check exists so the cache decision
// remains compilable and does not treat a directory with no write bit as
// writable on platforms without POSIX access(2).
func userWritableDirectory(dir string) bool {
	if dir == "" {
		return false
	}
	info, err := os.Stat(dir)
	return err == nil && info.IsDir() && info.Mode().Perm()&0o200 != 0
}
