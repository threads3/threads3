// Package logx is the project's logging facade.
package logx

import (
	"io"
	"log"
)

var std = log.New(io.Discard, "", 0)

// SetOutput redirects log output.
func SetOutput(w io.Writer) { std.SetOutput(w) }

// Debugf logs a debug message.
func Debugf(format string, args ...any) { std.Printf("debug: "+format, args...) }
