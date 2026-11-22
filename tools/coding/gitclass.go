package coding

import (
	"encoding/json"
	"strings"

	"github.com/threads3/threads3/tool"
)

// classifyBash guards against commands that would discard uncommitted
// working-tree changes. It is a guardrail for honest mistakes, not a
// shell parser for adversaries: it tokenizes simple quoting, then looks
// for git subcommands that drop work.
// A command asking to run outside the sandbox is classified
// tool.ClassOutsideSandbox (after git_discard, which keeps it sandboxed).
func classifyBash(input json.RawMessage) string {
	var args struct {
		Command        string `json:"command"`
		OutsideSandbox bool   `json:"outside_sandbox"`
	}
	if json.Unmarshal(input, &args) != nil || args.Command == "" {
		return ""
	}
	if c := classifyCommand(args.Command); c != "" {
		return c
	}
	if args.OutsideSandbox {
		return tool.ClassOutsideSandbox
	}
	return ""
}

// classifyCommand checks every pipeline segment plus one level of
// bash/sh -c nesting.
func classifyCommand(cmd string) string {
	for _, seg := range splitCmd(cmd) {
		if c := classifySegment(seg); c != "" {
			return c
		}
	}
	return ""
}

// splitCmd splits a command line on shell separators outside quotes.
func splitCmd(s string) []string {
	var segs []string
	var b strings.Builder
	var quote rune
	esc := false
	for _, r := range s {
		if esc {
			b.WriteRune(r)
			esc = false
			continue
		}
		if r == '\\' {
			esc = true
			b.WriteRune(r)
			continue
		}
		if quote != 0 {
			b.WriteRune(r)
			if r == quote {
				quote = 0
			}
			continue
		}
		switch r {
		case '\'', '"':
			quote = r
			b.WriteRune(r)
		case ';', '\n', '|', '&':
			segs = append(segs, b.String())
			b.Reset()
		default:
			b.WriteRune(r)
		}
	}
	segs = append(segs, b.String())
	return segs
}

// tokens splits a segment into words honoring simple quotes/escapes.
func tokens(s string) []string {
	var out []string
	var b strings.Builder
	var quote rune
	esc := false
	push := func() {
		if b.Len() > 0 {
			out = append(out, b.String())
			b.Reset()
		}
	}
	for _, r := range s {
		if esc {
			b.WriteRune(r)
			esc = false
			continue
		}
		if r == '\\' {
			esc = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
			continue
		}
		switch r {
		case '\'', '"':
			quote = r
		case ' ', '\t':
			push()
		case '(', ')':
			push()
		default:
			b.WriteRune(r)
		}
	}
	push()
	return out
}

var gitGlobalFlags = map[string]bool{
	"-C": true, "-c": true, "--git-dir": true, "--work-tree": true,
	"-P": true, "--no-pager": true, "--literal-pathspecs": true,
	"--exec-path": true, "--html-path": true, "--man-path": true,
	"--info-path": true, "-p": true, "--paginate": true,
}

// classifySegment inspects one command segment.
func classifySegment(seg string) string {
	ts := tokens(seg)
	for len(ts) > 0 {
		t := ts[0]
		switch {
		case strings.Contains(t, "=") && !strings.HasPrefix(t, "-"):
			ts = ts[1:] // VAR=val prefix
		case t == "env" || t == "command" || t == "sudo" || t == "builtin" || t == "exec":
			ts = ts[1:]
		case t == "bash" || t == "sh" || t == "zsh":
			// look one level into bash -c '...'
			for i := 1; i < len(ts); i++ {
				if ts[i] == "-c" && i+1 < len(ts) {
					return classifyCommand(ts[i+1])
				}
			}
			return ""
		default:
			goto cmd
		}
	}
	return ""
cmd:
	if len(ts) == 0 || ts[0] != "git" {
		return ""
	}
	// skip git global options
	ts = ts[1:]
	for len(ts) > 0 {
		t := ts[0]
		switch {
		case gitGlobalFlags[t] && !strings.Contains(t, "="):
			ts = ts[2:]
		case strings.HasPrefix(t, "--git-dir=") || strings.HasPrefix(t, "--work-tree=") ||
			strings.HasPrefix(t, "-c ") || strings.HasPrefix(t, "--exec-path=") ||
			strings.HasPrefix(t, "--literal-pathspecs"):
			ts = ts[1:]
		case strings.HasPrefix(t, "-"):
			ts = ts[1:]
		default:
			goto sub
		}
	}
	return ""
sub:
	if len(ts) == 0 {
		return ""
	}
	sub, args := ts[0], ts[1:]
	switch sub {
	case "checkout", "switch":
		var force, hasPaths, hasDashDash bool
		skipNext := false // arg after -b/-B/--orphan/-c/-C/-t/--track is a branch/ref, not a path
		for _, a := range args {
			if skipNext {
				skipNext = false
				continue
			}
			switch {
			case a == "--":
				hasDashDash = true
			case a == "-f" || a == "--force" || a == "-p" || a == "--patch" || a == "--discard-changes":
				force = true
			case a == "-b" || a == "-B" || a == "--orphan" || a == "-c" || a == "-C" || a == "-t" || a == "--track":
				skipNext = true
			case strings.HasPrefix(a, "-b") || strings.HasPrefix(a, "-B") || strings.HasPrefix(a, "--orphan") || a == "--detach" || a == "-d":
			case strings.HasPrefix(a, "-"):
			case a == "." || strings.ContainsRune(a, '.') || strings.ContainsRune(a, '/'):
				hasPaths = true
			}
		}
		if sub == "switch" && force {
			return "git_discard"
		}
		if sub == "checkout" && (hasDashDash || force || hasPaths) {
			return "git_discard"
		}
	case "restore":
		staged, worktree := false, false
		for _, a := range args {
			if a == "--staged" || a == "-S" {
				staged = true
			}
			if a == "--worktree" || a == "-W" {
				worktree = true
			}
		}
		if !(staged && !worktree) {
			return "git_discard"
		}
	case "reset":
		for _, a := range args {
			if a == "--hard" || a == "--merge" {
				return "git_discard"
			}
		}
	case "clean":
		force, dry := false, false
		for _, a := range args {
			switch {
			case a == "-n" || a == "--dry-run":
				dry = true
			case a == "--force":
				force = true
			case strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], 'f'):
				force = true
			}
		}
		if force && !dry {
			return "git_discard"
		}
	case "stash":
		if len(args) > 0 && (args[0] == "drop" || args[0] == "clear") {
			return "git_discard"
		}
	}
	return ""
}
