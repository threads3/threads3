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
	args := []string{"--ro-bind", "/", "/"}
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
	args = append(args, "--tmpfs", "/tmp", "--dev", "/dev",
		"--proc", "/proc", "--die-with-parent")
	if !s.Network {
		args = append(args, "--unshare-net")
	}
	return append(args, "--")
}
