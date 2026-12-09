//go:build darwin || linux

package coding

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
)

// processesSupported reports whether process groups plus /ps ownership
// probes are available for safe background-process management.
const processesSupported = true

// detachProcess puts the command in its own process group. Signals then reach
// shell children spawned by the command instead of only the shell leader.
func detachProcess(cmd *exec.Cmd) {
	attr := sysProcAttr()
	cmd.SysProcAttr = attr
}

// processStartToken is the OS-reported process start time. It is stored
// verbatim and compared verbatim before recovery kills a pid, preventing a
// recycled pid from being mistaken for the original child.
var processStartToken = func(pid int) string {
	out, err := exec.Command("ps", "-o", "lstart=", "-p", strconvItoa(pid)).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// lockProcessMetadata serializes read-modify-write lease updates across
// independent agent processes sharing one project state directory. Unlike the
// session log's ownership lock this is blocking: every critical section is a
// small atomic metadata replace, so waiting is shorter-lived and lossless.
func lockProcessMetadata(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

var processAlive = func(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

// processGroupAlive reports whether any member of the process group remains.
// The shell leader can exit while background workers keep the group alive, so
// liveness of the leader pid alone is not a complete lease state.
func processGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || err == syscall.EPERM
}

func signalTermGroup(pgid int) error {
	return syscall.Kill(-pgid, syscall.SIGTERM)
}

func signalKillGroup(pgid int) error {
	return syscall.Kill(-pgid, syscall.SIGKILL)
}

func strconvItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
