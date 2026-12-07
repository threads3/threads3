//go:build !darwin && !linux && !windows

package assets

import "context"

func lockFile(context.Context, string) (func(), error) { return func() {}, nil }
