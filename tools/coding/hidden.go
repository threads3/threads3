package coding

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/threads3/threads3/tool"
)

// hidden decides which paths a call may not touch: HiddenPaths (usually the
// engine state directory, which holds the server token) are never read,
// listed, searched or written; HiddenReadable are exceptions inside them that
// may be read but not written. Paths are matched by file identity
// (os.SameFile on the path or one of its ancestors), never by spelling, so
// case variants on case-insensitive filesystems, symlinks and ".." all land
// on the same root.
type hidden struct {
	roots    []os.FileInfo
	readable []os.FileInfo
}

func statAll(paths []string) []os.FileInfo {
	var out []os.FileInfo
	for _, p := range paths {
		if st, err := os.Stat(p); err == nil { // a root that does not exist protects nothing
			out = append(out, st)
		}
	}
	return out
}

func newHidden(c tool.Call) hidden {
	return hidden{roots: statAll(c.HiddenPaths), readable: statAll(c.HiddenReadable)}
}

func (h hidden) active() bool { return len(h.roots) > 0 }

// inside reports whether p, or any ancestor of p, is one of infos. The walk
// starts at p itself; a non-existent leaf (a file about to be created) is
// skipped, its parents are still checked.
func inside(infos []os.FileInfo, p string) bool {
	if len(infos) == 0 {
		return false
	}
	for cur := p; ; {
		if st, err := os.Stat(cur); err == nil {
			for _, r := range infos {
				if os.SameFile(r, st) {
					return true
				}
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}

// denied reports whether the resolved path is off limits (write: the access
// modifies it, so read exceptions do not apply).
func (h hidden) denied(resolved string, write bool) bool {
	if !inside(h.roots, resolved) {
		return false
	}
	return write || !inside(h.readable, resolved)
}

// deniedEntry is denied for a directory entry found while walking. Plain
// files need no check (their directory was already checked when entered); a
// directory is compared with the roots (its subtree is then never entered)
// and a symlink is resolved and checked like any path.
func (h hidden) deniedEntry(p string, d os.DirEntry) bool {
	if !h.active() || d == nil {
		return false
	}
	switch {
	case d.Type()&os.ModeSymlink != 0:
		r, err := filepath.EvalSymlinks(p)
		if err != nil {
			return false
		}
		return h.denied(r, false)
	case d.IsDir():
		st, err := os.Stat(p)
		if err != nil {
			return false
		}
		for _, r := range h.roots {
			if os.SameFile(r, st) {
				return true
			}
		}
	}
	return false
}

// resolveCall is resolvePath plus the hidden-path check.
func resolveCall(c tool.Call, p string, write bool) (string, error) {
	return resolveCallMode(c, p, write, true)
}

// resolveCallNoFollowFinal is resolveCall for operations that remove the
// final directory entry itself. It deliberately keeps that entry's symlink
// spelling while still checking the hidden roots conservatively.
func resolveCallNoFollowFinal(c tool.Call, p string, write bool) (string, error) {
	return resolveCallMode(c, p, write, false)
}

func resolveCallMode(c tool.Call, p string, write, followFinal bool) (string, error) {
	var resolved string
	var err error
	if followFinal {
		resolved, err = resolvePath(c.Workdir, p)
	} else {
		resolved, err = resolvePathNoFollowFinal(c.Workdir, p)
	}
	if err != nil {
		return "", err
	}
	if len(c.HiddenPaths) > 0 && newHidden(c).denied(resolved, write) {
		return "", fmt.Errorf("path is not accessible: %s", p)
	}
	return resolved, nil
}
