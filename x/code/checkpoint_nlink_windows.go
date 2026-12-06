//go:build windows

package code

import "os"

func multipleLinks(os.FileInfo) bool { return false }
