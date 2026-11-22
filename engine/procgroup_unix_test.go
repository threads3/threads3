//go:build darwin || linux

package engine_test

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup starts cmd in its own process group, as the process
// manager does.
func ownProcessGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
