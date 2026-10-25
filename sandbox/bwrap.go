package sandbox

import (
	"context"
	"os"
	"os/exec"
)

// bubblewrap implements Sandbox via Linux bwrap.
type bubblewrap struct{ path string }

func (b bubblewrap) Available() bool { return b.path != "" }

func (b bubblewrap) Wrap(ctx context.Context, s Spec, argv []string) (*exec.Cmd, error) {
	return exec.CommandContext(ctx, b.path,
		append(bwrapArgs(s), argv...)...), nil
}

// bwrapArgs builds the bind-mount argument list: everything read-only,
// workspace (and WritableRoots) writable in workspace-write mode,
// DenyWrite forced read-only, scratch tmpfs, no network unless asked.
func bwrapArgs(s Spec) []string {
	var args []string
	if s.RestrictReads {
		// no "/" mount: only the system directories, the read roots and the workspace
		for _, d := range []string{"/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/opt"} {
			args = append(args, "--ro-bind-try", d, d)
		}
		for _, r := range s.ReadRoots {
			if _, err := os.Stat(r); err == nil {
				args = append(args, "--ro-bind", r, r)
			}
		}
	} else {
		args = []string{"--ro-bind", "/", "/"}
	}
	bind := "--ro-bind"
	if s.Mode == ModeWorkspaceWrite {
		bind = "--bind"
	}
	if s.Workspace != "" {
		args = append(args, bind, s.Workspace, s.Workspace)
	}
	for _, w := range s.WritableRoots {
		if _, err := os.Stat(w); err == nil {
			args = append(args, "--bind", w, w)
		}
	}
	for _, d := range s.DenyWrite {
		if _, err := os.Stat(d); err == nil {
			args = append(args, "--ro-bind", d, d)
		}
	}
	// DenyRead: hide the path behind an empty tmpfs (a file: /dev/null), then
	// re-bind the AllowRead exceptions read-only on top.
	for _, d := range s.DenyRead {
		st, err := os.Stat(d)
		if err != nil {
			continue
		}
		if st.IsDir() {
			args = append(args, "--tmpfs", d)
		} else {
			args = append(args, "--ro-bind", "/dev/null", d)
		}
	}
	for _, a := range s.AllowRead {
		if _, err := os.Stat(a); err == nil {
			args = append(args, "--ro-bind", a, a)
		}
	}
	args = append(args, "--tmpfs", "/tmp", "--dev", "/dev",
		"--unshare-pid", "--proc", "/proc", "--die-with-parent")
	if !s.Network { // also isolates loopback (NoLocalNetwork is implied)
		args = append(args, "--unshare-net")
	}
	return append(args, "--")
}
