//go:build darwin || linux

// Package flock provides an exclusive non-blocking lock file guarding a
// state directory so only one coordinator process owns it.
package flock

import (
	"os"
	"path/filepath"
	"syscall"

	"github.com/threads3/framework/schema"
)

// Lock holds an acquired file lock.
type Lock struct {
	f *os.File
}

// Acquire takes an exclusive non-blocking flock on <dir>/LOCK. If another
// coordinator holds it, the error is a schema.Error with
// CodeStateConflict.
func Acquire(dir string) (*Lock, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "LOCK")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if err == syscall.EWOULDBLOCK || err == syscall.EAGAIN {
			return nil, schema.Errorf(schema.CodeStateConflict,
				"another coordinator holds %s", dir)
		}
		return nil, err
	}
	return &Lock{f: f}, nil
}

// Release drops the lock and removes the handle.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	err := l.f.Close()
	l.f = nil
	return err
}
