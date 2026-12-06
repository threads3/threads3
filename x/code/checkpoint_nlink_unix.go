//go:build unix

package code

import (
	"os"
	"syscall"
)

func multipleLinks(st os.FileInfo) bool {
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		return sys.Nlink > 1
	}
	return false
}
