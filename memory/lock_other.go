//go:build !darwin && !linux

package memory

// lockFile is a no-op on platforms without flock; atomic rename still
// keeps the file consistent for a single writer.
func lockFile(path string) (func(), error) {
	return func() {}, nil
}
