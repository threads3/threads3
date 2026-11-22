package main

import (
	"fmt"
	"runtime"
	"runtime/debug"

	"github.com/threads3/threads3/version"
)

// versionLine reports the framework version, plus the module version and
// VCS revision the binary was built from when the build recorded them.
func versionLine() string {
	line := fmt.Sprintf("threads3 %s (%s, %s/%s)", version.Version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return line
	}
	if v := bi.Main.Version; v != "" && v != "(devel)" && v != "v"+version.Version {
		line += " module " + v
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && len(s.Value) >= 12 {
			line += " rev " + s.Value[:12]
		}
	}
	return line
}
