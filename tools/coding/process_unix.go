//go:build darwin || linux

package coding

import (
	"os"
	"os/exec"
	"strconv"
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
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconvItoa(pid)).Output()
	if err != nil {
		// The pid exists but its state could not be inspected; conservatively
		// treat it as live rather than risking a wrong-owner cleanup decision.
		return true
	}
	return !strings.Contains(strings.TrimSpace(string(out)), "Z")
}

// processGroupAlive reports whether any non-zombie member of the process
// group remains. The shell leader can exit while background workers keep the
// group alive, so liveness of the leader pid alone is not a complete lease
// state. Zombie members still accept signal-zero probes but cannot do work;
// counting them would strand a lease forever when the coding agent runs under
// a non-reaping init process.
func processGroupAlive(group int) bool {
	if group <= 0 {
		return false
	}
	err := syscall.Kill(-group, 0)
	if err != nil && err != syscall.EPERM {
		return false
	}
	out, err := exec.Command("ps", "-eo", "pid=,pgid=,stat=").Output()
	if err != nil {
		// ps is already required for ownership tokens. If it unexpectedly fails,
		// conservatively treat the group as live rather than marking supervised
		// work complete while it may still be running.
		return true
	}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		memberGroup, err := strconv.Atoi(fields[1])
		if err != nil || memberGroup != group {
			continue
		}
		if !strings.Contains(fields[2], "Z") {
			return true
		}
	}
	return false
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
