//go:build threads3_nosqlite

package deep_test

import (
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
)

// Built without SQLite, an agent without a store says what to pass.
func TestNoSQLiteNeedsAStore(t *testing.T) {
	if _, err := deep.New(fake.Script(fake.Reply("hi")), deep.WithStateDir(t.TempDir())); err == nil || !strings.Contains(err.Error(), "deep.WithStore") {
		t.Fatalf("New without a store: %v", err)
	}
	a, err := deep.New(fake.Script(fake.Reply("hi")), deep.InMemory())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if out, err := a.Run(ctx, "hello"); err != nil || out != "hi" {
		t.Fatalf("%q %v", out, err)
	}
}
