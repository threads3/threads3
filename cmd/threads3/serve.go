package main

import (
	"github.com/threads3/framework/serveapp"
)

// validateListenAddr rejects non-loopback addresses unless allowRemote.
func validateListenAddr(addr string, allowRemote bool) error {
	return serveapp.ValidateListenAddr(addr, allowRemote)
}

// loadOrCreateToken reads (or creates) the bearer token file.
func loadOrCreateToken(path string) (string, error) {
	return serveapp.LoadOrCreateToken(path)
}

// serveCmd implements `threads3 serve`.
func serveCmd(args []string) {
	if err := serveapp.Main(args, nil, nil); err != nil {
		fatal(err)
	}
}
