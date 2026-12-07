//go:build !unix && !windows

package evals

import "os/exec"

func configureCommandTree(cmd *exec.Cmd) {
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return cmd.Process.Kill()
	}
}
