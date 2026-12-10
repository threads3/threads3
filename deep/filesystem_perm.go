package deep

import (
	"slices"
	"strings"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tools/coding"
)

// Operation is what a permission rule governs.
type Operation string

const (
	OpRead  Operation = "read"  // ls, read_file, glob, grep
	OpWrite Operation = "write" // write_file, edit_file, delete
)

// Permission is one filesystem permission rule (Deep Agents'
// permissions): the first rule whose operations and paths (globs, "**"
// spans directories) match decides; without a match the operation is
// allowed. Rules apply to the file tools; on a sandboxed LocalShellBackend
// the literal-path Deny/Ask rules also confine execute (ShellRules).
type Permission struct {
	Operations []Operation
	Paths      []string
	// Deny refuses; Ask pauses for a human decision (Deep Agents'
	// filesystem permission interrupts); otherwise the rule allows.
	Deny bool
	Ask  bool
}

// AskFor builds a rule that pauses matching operations for approval.
func AskFor(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths, Ask: true}
}

// Allow builds a rule letting matching operations through.
func Allow(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths}
}

// Deny builds a rule refusing matching operations.
func Deny(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths, Deny: true}
}

// Read, Write and ReadWrite are operation sets for Allow / Deny.
var (
	Read      = []Operation{OpRead}
	Write     = []Operation{OpWrite}
	ReadWrite = []Operation{OpRead, OpWrite}
)

// matchPath reports whether virtual path p matches glob pattern pat
// ("/workspace/**" also matches "/workspace" itself).
func matchPath(pat, p string) bool {
	pat = cleanPath(pat)
	if strings.HasSuffix(pat, "/**") && p == strings.TrimSuffix(pat, "/**") {
		return true
	}
	return coding.MatchGlob(strings.TrimPrefix(pat, "/"), strings.TrimPrefix(p, "/"))
}

// allowed applies rules to op on p.
func allowed(rules []Permission, op Operation, p string) bool {
	ok, ask := decide(rules, op, p)
	return ok && !ask
}

// decide is the first matching rule's verdict: allowed, and whether it
// needs a human decision first.
func decide(rules []Permission, op Operation, p string) (ok, ask bool) {
	for _, r := range rules {
		if !slices.Contains(r.Operations, op) {
			continue
		}
		for _, pat := range r.Paths {
			if matchPath(pat, p) {
				return !r.Deny, r.Ask && !r.Deny
			}
		}
	}
	return true, false
}

// ShellRules compiles permission rules into OS-sandbox denials for the
// execute tool's shell, so a denied path is closed to `cat` as it is to
// read_file. Deny and Ask rules (a shell cannot ask) whose paths are a
// literal directory or file, optionally ending in "/**", become
// DenyRead / DenyWrite.
//
// A recursive Allow-read rule ending in "/**" can become an AllowRead
// exception inside a later denied parent, but only when no earlier
// restrictive rule can overlap it. This conservative ordering matters
// because the operating-system sandbox re-binds a whole directory: if a
// protected child were hidden first and the allowed parent were then
// re-bound, that re-bind would expose the child even though the file tools
// still deny it. Exact Allow paths are intentionally not compiled into
// exceptions: permission rules do not say whether an exact path is a file
// or a directory, and re-binding a directory would incorrectly expose its
// children even though exact file-tool permission does not cover them.
// Patterns with wildcards elsewhere ("/**/*.pem") cannot be expressed as
// sandbox paths and are left to the file tools (skipped lists them). The
// sandbox can be stricter than the file tools (an allowed write inside a
// denied directory), never looser.
func ShellRules(rules []Permission) (r backend.ShellRules, skipped []string) {
	type restrictivePath struct {
		path string
	}

	// readRestrictiveBefore records only the read-restrictive rules that precede
	// an allow. Write-only rules cannot make a read denied, so they must not
	// disable read exceptions. A later restrictive rule cannot refine that
	// allow because file permissions are first-match ordered, so it need not
	// disable the shell exception either. Non-literal read-restrictive
	// patterns are treated as opaque: they may overlap a later allow in ways
	// simple path-prefix reasoning cannot prove false, and shell compilation
	// must fail closed in that case.
	var readRestrictiveBefore []restrictivePath
	opaqueReadRestrictiveBefore := false
	var allowRead []string

	for _, rule := range rules {
		for _, pat := range rule.Paths {
			p, recursive, ok := literalPrefix(pat)
			read, write := slices.Contains(rule.Operations, OpRead), slices.Contains(rule.Operations, OpWrite)
			restrictive := rule.Deny || rule.Ask
			if !ok {
				if restrictive {
					skipped = append(skipped, pat)
					if read {
						opaqueReadRestrictiveBefore = true
					}
				}
				continue
			}
			if !restrictive {
				if read && recursive && !opaqueReadRestrictiveBefore {
					safe := true
					for _, prior := range readRestrictiveBefore {
						if under(p, prior.path) || under(prior.path, p) {
							safe = false
							break
						}
					}
					if safe {
						allowRead = append(allowRead, p)
					}
				}
				continue
			}

			if read {
				readRestrictiveBefore = append(readRestrictiveBefore, restrictivePath{path: p})
				r.DenyRead = append(r.DenyRead, p)
				for _, a := range allowRead {
					if a != p && under(a, p) {
						r.AllowRead = append(r.AllowRead, a)
					}
				}
			}
			if write {
				r.DenyWrite = append(r.DenyWrite, p)
			}
		}
	}
	return r, skipped
}

// literalPrefix is the host path a pattern covers when it is a literal path,
// optionally ending in "/**" (the path and everything below it). The second
// result reports that recursive trailing form; callers need it because an
// exact directory permission does not cover its children while an OS mount
// exception for that directory would. Permission patterns use slash-path
// glob escaping on every platform, so escaped glob metacharacters must be
// decoded before the path is handed to the OS sandbox; otherwise a Unix
// checkout containing a literal backslash would be protected at a
// doubled-backslash path that does not exist.
func literalPrefix(pat string) (path string, recursive bool, ok bool) {
	cleaned := cleanPath(pat)
	recursive = strings.HasSuffix(cleaned, "/**")
	p := strings.TrimSuffix(cleaned, "/**")
	if p == "" || p == "/" {
		return "", false, false
	}
	var literal strings.Builder
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '\\' {
			// path.Match requires a character after the escape. A trailing
			// escape is a malformed glob rather than a literal backslash, so it
			// cannot be represented safely as one sandbox path.
			if i+1 == len(p) {
				return "", false, false
			}
			i++
			literal.WriteByte(p[i])
			continue
		}
		if strings.ContainsRune("*?[{", rune(c)) {
			return "", false, false
		}
		literal.WriteByte(c)
	}
	return literal.String(), recursive, true
}
