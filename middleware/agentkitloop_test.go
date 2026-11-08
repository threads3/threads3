package middleware_test

import (
	"os"

	"github.com/threads3/framework/runtime"
)

// THREADS3_TEST_AGENTKIT_LOOP=1 runs this package's engines on the
// agentkit turn loop (design 23 R4).
func init() { runtime.SetForceAgentkitLoop(os.Getenv("THREADS3_TEST_AGENTKIT_LOOP") == "1") }
