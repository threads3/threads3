//go:build windows

package evals

import (
	"os/exec"
	"strconv"
)

func configureCommandTree(cmd *exec.Cmd) {
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		err := exec.Command("taskkill", "/pid", strconv.Itoa(cmd.Process.Pid), "/t", "/f").Run()
		if err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
}
