package backend

import (
	"context"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
)

// Clean always yields a clean absolute path inside "/", idempotently.
func FuzzClean(f *testing.F) {
	for _, s := range []string{"", ".", "..", "../../etc/passwd", "/a/../../b", "./x", " /a/b ", "a//b/./c", "/..", "\\..\\x", "/000/. /"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, p string) {
		c := Clean(p)
		if !strings.HasPrefix(c, "/") || path.Clean(c) != c || Clean(c) != c || !Under(c, "/") {
			t.Fatalf("Clean(%q) = %q", p, c)
		}
		for _, seg := range strings.Split(c, "/") {
			if seg == ".." {
				t.Fatalf("Clean(%q) = %q climbs", p, c)
			}
		}
	})
}

// Whatever path a model asks for, the Filesystem backend writes inside
// its root.
func FuzzFilesystemConfinement(f *testing.F) {
	for _, s := range []string{"/a.txt", "../escape.txt", "/../../escape.txt", "a/../../escape.txt", "/dir/./f", "..\\escape.txt", "/x/../../../y"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, p string) {
		if len(p) > 200 || strings.ContainsRune(p, 0) {
			return
		}
		parent := t.TempDir()
		root := filepath.Join(parent, "root")
		b := Filesystem(root)
		_ = b.Write(context.Background(), Clean(p), []byte("x"))
		_ = filepath.WalkDir(parent, func(q string, d fs.DirEntry, err error) error {
			if err != nil || q == parent || q == root {
				return nil
			}
			if rel, _ := filepath.Rel(root, q); rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				t.Fatalf("Write(%q) created %s outside the root", p, q)
			}
			return nil
		})
		if entries, _ := os.ReadDir(parent); len(entries) > 1 {
			t.Fatalf("Write(%q) left %d entries next to the root", p, len(entries))
		}
	})
}
