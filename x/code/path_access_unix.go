//go:build unix

package code

import "syscall"

// userWritableDirectory reports whether the current user can create entries in
// dir. POSIX requires both write permission and execute/search permission on
// the containing directory. The syscall package does not expose portable W_OK
// and X_OK constants across its Unix targets, so this uses their stable POSIX
// bit values (2 and 1) instead of approximating access from permission bits,
// which would miss ACLs and group membership.
func userWritableDirectory(dir string) bool {
	if dir == "" {
		return false
	}
	return syscall.Access(dir, 3) == nil
}
