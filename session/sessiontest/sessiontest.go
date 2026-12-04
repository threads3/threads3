// Package sessiontest is the compatibility facade of log/logtest.
package sessiontest

import (
	"testing"

	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

// Msg is a Message entry with one text block (role user or assistant).
func Msg(role schema.Role, text string) session.Entry { return logtest.Msg(role, text) }

// Run checks the stores made by fresh against the Store contract.
func Run(t *testing.T, fresh func(t *testing.T) session.Store) {
	logtest.Run(t, fresh)
}

// Projection checks that p is pure and incremental over es.
func Projection[V any](t *testing.T, p session.Projection[V], es []session.Entry, equal func(a, b V) bool) {
	logtest.Projection(t, p, es, equal)
}
