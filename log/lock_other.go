//go:build !darwin && !linux

package log

// lockFile is a no-op where flock is unavailable: write ownership is then
// enforced within one process only.
func lockFile(string) (func(), error) { return func() {}, nil }
