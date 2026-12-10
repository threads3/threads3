package sandbox

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// seatbelt implements Sandbox via macOS /usr/bin/sandbox-exec (SBPL).
type seatbelt struct{}

func (seatbelt) Available() bool {
	_, err := os.Stat("/usr/bin/sandbox-exec")
	return err == nil
}

func (seatbelt) Wrap(ctx context.Context, s Spec, argv []string) (*exec.Cmd, error) {
	args := append([]string{"-p", seatbeltProfile(s), "--"}, argv...)
	return exec.CommandContext(ctx, "/usr/bin/sandbox-exec", args...), nil
}

// sbpl quotes a string for SBPL, escaping backslashes and quotes.
func sbpl(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

// resolve returns EvalSymlinks(p) when it succeeds, else p.
func resolve(p string) string {
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	return p
}

// seatbeltProfile builds the SBPL profile: allow default, deny writes,
// re-allow workspace/scratch/device paths, deny DenyWrite, and gate the
// network. Later rules win over earlier ones.
func seatbeltProfile(s Spec) string {
	var b strings.Builder
	b.WriteString("(version 1)\n(allow default)\n")
	// Signal isolation: processes inside the sandbox may only signal each
	// other — never unrelated user processes (e.g. a stray `kill <pid>`
	// must not reach the user's daemons).
	b.WriteString("(deny signal)\n(allow signal (target same-sandbox))\n(deny file-write*)\n")

	var allows []string
	if s.Mode == ModeWorkspaceWrite && s.Workspace != "" {
		allows = append(allows, s.Workspace)
	}
	allows = append(allows, s.WritableRoots...)
	if t := os.Getenv("TMPDIR"); t != "" {
		allows = append(allows, t)
	}
	allows = append(allows, "/private/tmp")
	seen := map[string]bool{}
	for _, p := range allows {
		p = resolve(p)
		if seen[p] {
			continue
		}
		seen[p] = true
		fmt.Fprintf(&b, "(allow file-write* (subpath %s))\n", sbpl(p))
	}
	b.WriteString(`(allow file-write* (literal "/dev/null") (literal "/dev/tty") (regex #"^/dev/fd/"))` + "\n")
	for _, d := range s.DenyWrite {
		fmt.Fprintf(&b, "(deny file-write* (subpath %s))\n", sbpl(resolve(d)))
	}
	// Reads: the allowlist first (when restricted), then DenyRead, then the
	// AllowRead exceptions — later rules win, so the order matters.
	if s.RestrictReads {
		// the root directory itself must be readable for bash (getcwd/readdir "/")
		b.WriteString("(deny file-read*)\n(allow file-read-metadata)\n(allow file-read* (literal \"/\"))\n")
		roots := append([]string(nil), restrictedSystemRoots()...)
		// Scratch is part of the execution contract as well as a write location:
		// compilers and test harnesses regularly create a temporary file in one
		// subprocess phase and reopen it in another. Restricting reads without
		// these roots would therefore make the write allowlist misleading. The
		// per-user TMPDIR stays narrower than all of /var/folders, while /tmp
		// covers the shared POSIX scratch path (and resolves to /private/tmp on
		// macOS before the rule is emitted).
		if t := os.Getenv("TMPDIR"); t != "" {
			roots = append(roots, t)
		}
		roots = append(roots, "/tmp")
		roots = append(roots, s.ReadRoots...)
		if s.Workspace != "" {
			roots = append(roots, s.Workspace)
		}
		seen := map[string]bool{}
		for _, p := range roots {
			p = resolve(p)
			if seen[p] {
				continue
			}
			seen[p] = true
			fmt.Fprintf(&b, "(allow file-read* (subpath %s))\n", sbpl(p))
		}
	}
	for _, d := range s.DenyRead {
		fmt.Fprintf(&b, "(deny file-read* (subpath %s))\n", sbpl(resolve(d)))
	}
	for _, d := range s.AllowRead {
		fmt.Fprintf(&b, "(allow file-read* (subpath %s))\n", sbpl(resolve(d)))
	}
	if !s.Network && s.NoLocalNetwork {
		b.WriteString("(deny network*)\n")
	} else if !s.Network {
		// Network off still permits Unix sockets and local TCP/UDP so dev
		// servers and their tests work, while remote hosts stay
		// unreachable. Seatbelt's "localhost" matches every local
		// interface address, so a server bound to 0.0.0.0 is reachable
		// from the LAN — a known limitation (bind to 127.0.0.1).
		b.WriteString("(deny network*)\n(allow network* (local unix))\n" +
			`(allow network-bind (local ip "localhost:*"))` + "\n" +
			`(allow network-inbound (local ip "localhost:*"))` + "\n" +
			`(allow network-outbound (remote ip "localhost:*"))` + "\n")
	}
	return b.String()
}

// restrictedSystemRoots are the system locations a process needs to read in
// RestrictReads mode (the dynamic linker, frameworks, certificates, tools).
func restrictedSystemRoots() []string {
	out := []string{"/usr", "/bin", "/sbin", "/System", "/Library", "/private/etc", "/private/var/db", "/dev", "/private/var/select"}
	for _, p := range []string{"/opt/homebrew", "/usr/local"} {
		if _, err := os.Stat(p); err == nil {
			out = append(out, p)
		}
	}
	return out
}
