//go:build darwin || linux

package runtime

import (
	"os/exec"
	"strings"
	"syscall"
)

// procSupported reports whether this platform supports managed
// background processes (process groups + ps ownership checks).
const procSupported = true

// detachProc puts the command in its own process group so signals reach
// the whole group and the process survives its caller.
func detachProc(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// procStartTime reads the process's OS start time (`ps -o lstart=`); the
// raw string is stored on the lease and compared verbatim on recovery so
// a recycled pid is never killed by mistake. It is a var to give tests
// a seam.
var procStartTime = func(pid int) string {
	out, err := exec.Command("ps", "-o", "lstart=", "-p",
		itoa(pid)).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// procAlive reports whether pid exists (kill(pid, 0) succeeds). A zombie
// counts as alive until reaped.
var procAlive = func(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

// termGroup SIGTERMs a process group.
func termGroup(pgid int) error {
	return syscall.Kill(-pgid, syscall.SIGTERM)
}

// killGroup SIGKILLs a process group.
func killGroup(pgid int) error {
	return syscall.Kill(-pgid, syscall.SIGKILL)
}

func itoa(n int) string {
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
