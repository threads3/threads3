package backend

import (
	"path"
	"strings"
)

// A subset of gitignore semantics: comments, !negation, trailing-/ dir-only,
// patterns without a slash match the basename at any level, patterns with a
// slash are anchored at the .gitignore's directory, * ? [] never cross /, and
// ** spans any number of segments. Escaped \! \# and .git/info/exclude are
// not handled.
type ignorePattern struct {
	base     string // directory of the .gitignore, "" for the root
	dirOnly  bool
	negate   bool
	basename bool   // no slash → match the file name at any level
	name     string // basename pattern
	segs     []string
}

func parseIgnore(base string, data []byte) []ignorePattern {
	var out []ignorePattern
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimRight(line, " \t\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		var p ignorePattern
		if strings.HasPrefix(line, "!") {
			p.negate = true
			line = line[1:]
		}
		if strings.HasSuffix(line, "/") {
			p.dirOnly = true
			line = strings.TrimSuffix(line, "/")
		}
		anchored := strings.HasPrefix(line, "/") || strings.Contains(line, "/")
		line = strings.TrimPrefix(line, "/")
		if line == "" {
			continue
		}
		p.base = base
		if anchored {
			p.segs = strings.Split(line, "/")
		} else {
			p.basename = true
			p.name = line
		}
		out = append(out, p)
	}
	return out
}

// matches reports whether the pattern ignores the root-relative path p.
// The caller evaluates patterns in order; the last match wins.
func (p ignorePattern) matches(rel string, isDir bool) bool {
	if p.dirOnly && !isDir {
		return false
	}
	if p.base != "" {
		if rel != p.base && !strings.HasPrefix(rel, p.base+"/") {
			return false
		}
		rel = strings.TrimPrefix(strings.TrimPrefix(rel, p.base), "/")
	}
	if p.basename {
		_, name := path.Split(rel)
		ok, err := path.Match(p.name, name)
		return err == nil && ok
	}
	return matchSegs(p.segs, strings.Split(rel, "/"))
}

// matchSegs matches path segments against pattern segments; "**" consumes
// zero or more segments, the rest go through path.Match.
func matchSegs(pat, segs []string) bool {
	if len(pat) == 0 {
		return len(segs) == 0
	}
	if pat[0] == "**" {
		for i := 0; i <= len(segs); i++ {
			if matchSegs(pat[1:], segs[i:]) {
				return true
			}
		}
		return false
	}
	if len(segs) == 0 {
		return false
	}
	ok, err := path.Match(pat[0], segs[0])
	if err != nil || !ok {
		return false
	}
	return matchSegs(pat[1:], segs[1:])
}

// ignores accumulates .gitignore patterns while a directory tree is walked:
// ancestors are loaded first, then each visited directory's own .gitignore,
// so deeper rules win. Ignored directories are never entered, matching git.
type ignores struct {
	pats []ignorePattern
	seen map[string]bool
}

// load parses dir's .gitignore (content nil = absent) unless already loaded.
func (ig *ignores) load(dir string, content []byte) {
	if dir == "." {
		dir = ""
	}
	if ig.seen == nil {
		ig.seen = map[string]bool{}
	}
	if ig.seen[dir] {
		return
	}
	ig.seen[dir] = true
	ig.pats = append(ig.pats, parseIgnore(dir, content)...)
}

// ignored reports whether the root-relative path p is ignored; the last
// matching pattern decides (deeper .gitignore files loaded later win).
func (ig *ignores) ignored(p string, isDir bool) bool {
	on := false
	for _, pat := range ig.pats {
		if pat.matches(p, isDir) {
			on = !pat.negate
		}
	}
	return on
}

type ignoreFrame struct {
	dir string
	n   int
}

// ignoreAncestors lists the directories whose .gitignore rules govern a
// recursive listing rooted at start (".", then each ancestor, then start).
func ignoreAncestors(start string) []string {
	if start == "." {
		return []string{"."}
	}
	parts := strings.Split(start, "/")
	out := make([]string, 0, len(parts)+1)
	out = append(out, ".")
	for i := 1; i <= len(parts); i++ {
		out = append(out, strings.Join(parts[:i], "/"))
	}
	return out
}

// underDir reports whether q is dir or below it (root-relative paths, "." is
// the root).
func underDir(dir, q string) bool {
	return dir == "." || q == dir || strings.HasPrefix(q, dir+"/")
}
