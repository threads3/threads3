package kernel_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func TestOnCommitIsAtomicWithTheTaskOutcome(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var refuse atomic.Bool
	refuse.Store(true)
	var runs atomic.Int32
	g := kernel.New(log).
		AddNode("book", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			runs.Add(1)
			kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error {
				if _, err := tx.Tasks().Ensure(ctx, "acme", "booking-1"); err != nil {
					return err
				}
				if refuse.Load() {
					return errors.New("constraint violated")
				}
				return nil
			})
			return kernel.Update(log.Set([]string{"booked"})), nil
		}).
		AddEdge(kernel.START, "book")
	r := must(t, g, kernel.WithCheckpointer(storesaver.New(st, "acme")))

	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil {
		t.Fatal("expected the commit to fail")
	}
	exists := func() bool {
		var found bool
		st.Transact(ctx, func(tx store.Tx) error {
			_, err := tx.Tasks().Get(ctx, "acme", "booking-1")
			found = schema.CodeOf(err) != schema.CodeNotFound
			return nil
		})
		return found
	}
	if exists() {
		t.Fatal("domain write committed although the task outcome was not")
	}
	refuse.Store(false)
	res, err := r.Invoke(ctx, kernel.Thread("t"), nil) // the task was not recorded: it runs again
	if err != nil || len(log.Get(res.State)) != 1 || runs.Load() != 2 || !exists() {
		t.Fatalf("%v runs=%d exists=%v", err, runs.Load(), exists())
	}

	// A checkpointer without transactions refuses OnCommit loudly.
	mem := must(t, g)
	if _, err := mem.Invoke(ctx, kernel.Thread("m"), kernel.Values()); err == nil {
		t.Fatal("OnCommit on the memory saver succeeded")
	}
}
