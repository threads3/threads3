// Package blob stores large tool outputs outside the run database.
// Refs have the form "blob:sha256:<hex>"; the local implementation lays
// content-addressed files under <dir>/sha256/<ab>/<hash> with an atomic
// temp-write/fsync/rename.
package blob

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/threads3/schema"
)

// Ref identifies a stored blob.
type Ref = string

// Prefix of every blob reference.
const Prefix = "blob:sha256:"

// Store persists byte blobs by content hash.
type Store interface {
	// Put stores data and returns its content-addressed ref.
	Put(ctx context.Context, data []byte) (Ref, error)
	// Open returns a reader for ref's content.
	Open(ref Ref) (io.ReadCloser, error)
	// Stat returns the content length of ref.
	Stat(ref Ref) (int64, error)
}

// FS is a filesystem-backed Store rooted at a directory.
type FS struct{ dir string }

// Open returns a Store rooted at dir (created on first Put).
func Open(dir string) *FS { return &FS{dir: dir} }

func (f *FS) path(ref Ref) (string, error) {
	h, ok := strings.CutPrefix(ref, Prefix)
	if !ok || len(h) != sha256.Size*2 || !isHex(h) {
		return "", schema.Errorf(schema.CodeInvalidInput, "invalid blob ref %q", ref)
	}
	return filepath.Join(f.dir, "sha256", h[:2], h), nil
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// Put writes data atomically: temp file, fsync, rename.
func (f *FS) Put(_ context.Context, data []byte) (Ref, error) {
	sum := sha256.Sum256(data)
	ref := Prefix + hex.EncodeToString(sum[:])
	dst, err := f.path(ref)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(dst); err == nil {
		return ref, nil // already stored
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		return "", err
	}
	return ref, nil
}

// Open returns a reader for ref.
func (f *FS) Open(ref Ref) (io.ReadCloser, error) {
	p, err := f.path(ref)
	if err != nil {
		return nil, err
	}
	fd, err := os.Open(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, schema.Errorf(schema.CodeNotFound, "blob %s not found", ref)
		}
		return nil, err
	}
	return fd, nil
}

// Stat returns the content length of ref.
func (f *FS) Stat(ref Ref) (int64, error) {
	p, err := f.path(ref)
	if err != nil {
		return 0, err
	}
	fi, err := os.Stat(p)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, schema.Errorf(schema.CodeNotFound, "blob %s not found", ref)
		}
		return 0, err
	}
	return fi.Size(), nil
}

// Validate reports whether ref is well-formed.
func Validate(ref Ref) error {
	h, ok := strings.CutPrefix(ref, Prefix)
	if !ok || len(h) != sha256.Size*2 {
		return fmt.Errorf("invalid blob ref %q", ref)
	}
	return nil
}
