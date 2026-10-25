//go:build darwin

package sandbox

import (
	"os"
	"syscall"
)

func sig0() os.Signal { return syscall.Signal(0) }
