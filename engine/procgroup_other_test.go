//go:build !darwin && !linux

package engine_test

import "os/exec"

func ownProcessGroup(*exec.Cmd) {}
