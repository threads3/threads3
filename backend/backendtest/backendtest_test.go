package backendtest_test

import (
	"runtime"
	"testing"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/backend/backendtest"
	"github.com/threads3/threads3/sandbox"
)

func TestFilesystem(t *testing.T) {
	backendtest.Run(t, func(t *testing.T) backend.Backend { return backend.Filesystem(t.TempDir()) })
}

func TestLocalShell(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("bash backends need darwin or linux")
	}
	backendtest.Run(t, func(t *testing.T) backend.Backend {
		return backend.LocalShell(t.TempDir(), sandbox.Spec{Mode: sandbox.ModeNone})
	})
}

func TestComposite(t *testing.T) {
	backendtest.Run(t, func(t *testing.T) backend.Backend {
		return backend.Composite(backend.Filesystem(t.TempDir()), map[string]backend.Backend{"/dir/sub/": backend.Filesystem(t.TempDir())})
	})
}
