package script_test

import (
	"context"
	"testing"

	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/govern/script"
)

// The first evaluation of a process compiles the interpreter, which takes
// longer than the shortest middleware timeout; after Warm the first call
// fits it. (This file sorts first so nothing else has warmed up yet.)
func TestWarmBeforeShortTimeout(t *testing.T) {
	script.Warm()
	ctx, cancel := context.WithTimeout(context.Background(), remote.MinTimeout)
	defer cancel()
	if _, err := script.Caller(`function handle() { return {}; }`, script.Options{})(ctx, &remote.Request{}); err != nil {
		t.Fatal(err)
	}
}
