// Package id generates unique identifiers.
package id

import (
	"crypto/rand"
	"encoding/hex"
)

// New returns a 16-byte random hex identifier with the given prefix.
func New(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}
