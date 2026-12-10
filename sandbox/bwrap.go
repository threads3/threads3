package sandbox

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// bubblewrap implements Sandbox via Linux bwrap.
type bubblewrap struct{ path string }

func (b bubblewrap) Available() bool { return b.path != "" }

func (b bubblewrap) Wrap(ctx context.Context, s Spec, argv []string) (*exec.Cmd, error) {
	return exec.CommandContext(ctx, b.path,
		append(bwrapArgs(s), argv...)...), nil
}

// bwrapSystemDirs are the directories a read-restricted sandbox sees.
var bwrapSystemDirs = []string{"/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/opt"}

// bwrapArgs builds the bind-mount argument list: everything read-only,
// workspace (and WritableRoots) writable in workspace-write mode,
// DenyWrite forced read-only, scratch tmpfs, no network unless asked.
//
// bwrap mounts in argument order, a later mount covering an earlier one:
// base view → scratch /tmp, /dev, /proc → read roots → workspace and
// writable roots → DenyWrite → DenyRead → AllowRead. DenyWrite and
// AllowRead only re-mount paths already visible, never bringing in host
// paths the base view or the scratch /tmp hides.
func bwrapArgs(s Spec) []string {
	var args []string
	if s.RestrictReads {
		// no "/" mount: only the system directories, the read roots and the workspace
		for _, d := range bwrapSystemDirs {
			args = append(args, "--ro-bind-try", d, d)
		}
	} else {
		args = []string{"--ro-bind", "/", "/"}
	}
	args = append(args, "--tmpfs", "/tmp", "--dev", "/dev", "--proc", "/proc")
	if s.RestrictReads && s.Network {
		// A restricted networked namespace still has to resolve hostnames. Many
		// systemd distributions implement /etc/resolv.conf as a symlink into
		// /run, and the narrow base view deliberately does not expose /run.
		// Mount only the final resolver file (creating its empty parent
		// directories as mount scaffolding) instead of broadening the sandbox
		// to all of /run, which can contain unrelated runtime service state.
		args = append(args, bwrapResolverArgs()...)
	}
	var bound []string // host paths mounted over the base view and the scratch /tmp
	// ReadRoots are explicit host grants in either read posture. In restricted
	// mode they are part of the allowlist; in unrestricted mode the root mount
	// already covers most of them, but this explicit bind is still required for
	// roots below /tmp because the scratch tmpfs shadows that part of the host
	// view. Mounting an explicitly granted path read-only here does not widen
	// the unrestricted view; it restores exactly what the scratch mount hid.
	for _, r := range s.ReadRoots {
		r = resolve(r)
		if _, err := os.Stat(r); err == nil {
			args = append(args, "--ro-bind", r, r)
			bound = append(bound, r)
		}
	}
	bind := "--ro-bind"
	if s.Mode == ModeWorkspaceWrite {
		bind = "--bind"
	}
	if s.Workspace != "" {
		ws := resolve(s.Workspace)
		args = append(args, bind, ws, ws)
		bound = append(bound, ws)
	}
	for _, w := range s.WritableRoots {
		w = resolve(w)
		if _, err := os.Stat(w); err == nil {
			args = append(args, "--bind", w, w)
			bound = append(bound, w)
		}
	}
	tmpRoot := resolve("/tmp")
	visible := func(p string) bool {
		switch {
		case underAny(p, bound):
			return true
		case under(p, "/tmp"), under(p, tmpRoot), under(p, "/dev"), under(p, "/proc"):
			return false
		}
		return !s.RestrictReads || underAny(p, bwrapSystemDirs)
	}
	for _, raw := range s.DenyWrite {
		d := resolve(raw)
		if _, err := os.Stat(d); err == nil && visible(d) {
			args = append(args, "--ro-bind", d, d)
		}
	}
	// DenyRead: hide the path behind an empty read-only tmpfs (a file:
	// /dev/null), then re-bind the AllowRead exceptions read-only on top.
	var hidden []string
	seenHidden := map[string]bool{}
	for _, raw := range s.DenyRead {
		d := resolve(raw)
		if seenHidden[d] {
			continue
		}
		st, err := os.Stat(d)
		if err != nil {
			continue
		}
		seenHidden[d] = true
		if st.IsDir() {
			args = append(args, "--tmpfs", d)
			hidden = append(hidden, d)
		} else {
			args = append(args, "--ro-bind", "/dev/null", d)
		}
	}
	for _, raw := range s.AllowRead {
		a := resolve(raw)
		if _, err := os.Stat(a); err == nil && visible(a) {
			args = append(args, "--ro-bind", a, a)
		}
	}
	// read-only only now: the AllowRead mount points are made inside them
	for _, d := range hidden {
		args = append(args, "--remount-ro", d)
	}
	args = append(args, "--unshare-pid", "--die-with-parent")
	if !s.Network { // also isolates loopback (NoLocalNetwork is implied)
		args = append(args, "--unshare-net")
	}
	return append(args, "--")
}

// under reports whether p is root or below it.
func under(p, root string) bool {
	rel, err := filepath.Rel(root, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../")
}

func underAny(p string, roots []string) bool {
	for _, r := range roots {
		if under(p, r) {
			return true
		}
	}
	return false
}

// bwrapResolverArgs returns the narrow mount scaffolding needed when
// /etc/resolv.conf is a symlink whose final target lives outside the
// restricted system roots. The helper is separate from bwrapArgs so tests can
// exercise the path logic without depending on the host distribution's exact
// resolver configuration.
func bwrapResolverArgs() []string { return bwrapResolverArgsFor("/etc/resolv.conf") }

func bwrapResolverArgsFor(path string) []string {
	target, err := filepath.EvalSymlinks(path)
	if err != nil || target == path || underAny(target, bwrapSystemDirs) {
		return nil
	}
	// bwrap can bind a file only after the destination's parent exists in the
	// namespace. Collect parents nearest-first, then emit them shallowest-first
	// because --dir cannot create multiple nested levels in one operation.
	var parents []string
	for dir := filepath.Dir(target); dir != "/" && dir != "."; dir = filepath.Dir(dir) {
		if underAny(dir, bwrapSystemDirs) {
			break
		}
		parents = append(parents, dir)
	}
	var args []string
	for i := len(parents) - 1; i >= 0; i-- {
		args = append(args, "--dir", parents[i])
	}
	if _, err := os.Stat(target); err == nil {
		args = append(args, "--ro-bind", target, target)
	}
	return args
}
