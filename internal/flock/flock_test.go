//go:build darwin || linux

package flock

import (
	"testing"

	"github.com/threads3/framework/schema"
)

func TestSecondAcquireFails(t *testing.T) {
	dir := t.TempDir()
	l1, err := Acquire(dir)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	defer l1.Release()

	_, err = Acquire(dir)
	if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("second = %v", err)
	}

	l1.Release()
	l3, err := Acquire(dir)
	if err != nil {
		t.Fatalf("after release: %v", err)
	}
	l3.Release()
}
