//go:build !darwin && !linux

package runtime

import "os/exec"

// On unsupported platforms the manager still works for bookkeeping but
// Start fails with capability_missing.

const procSupported = false

func detachProc(*exec.Cmd)     {}
func procStartTime(int) string { return "" }
func procAlive(int) bool       { return false }
func termGroup(int) error      { return nil }
func killGroup(int) error      { return nil }
