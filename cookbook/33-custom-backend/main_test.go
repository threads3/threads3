package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/backend/backendtest"
)

func TestRun(t *testing.T) {
	var buf bytes.Buffer
	if err := run(context.Background(), false, &buf); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"2 revisions", "2. review"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, buf.String())
		}
	}
}

// The versioned store passes the contract every backend must pass.
func TestVersionedIsABackend(t *testing.T) {
	backendtest.Run(t, func(*testing.T) backend.Backend { return newVersioned() })
}
