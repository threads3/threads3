//go:build !darwin && !linux

package flock

import "github.com/threads3/framework/schema"

// Lock holds an acquired file lock.
type Lock struct{}

// Acquire reports that flock is unsupported on this platform.
func Acquire(dir string) (*Lock, error) {
	return nil, schema.Errorf(schema.CodeCapabilityMissing,
		"flock unsupported on this platform")
}

// Release is a no-op.
func (l *Lock) Release() error { return nil }
