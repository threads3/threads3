package middleware_test

import (
	"os"

	"github.com/threads3/framework/runtime"
)

// THREADS3_TEST_LEGACY_LOOP=1 runs this package's engines on the legacy
// kernel turn loop.
func init() { runtime.SetForceLegacyLoop(os.Getenv("THREADS3_TEST_LEGACY_LOOP") == "1") }
