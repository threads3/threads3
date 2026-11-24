package kernel_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/store"
)

func TestOnCommitRequiresTransactionalSaver(t *testing.T) {
	g := kernel.New(log).
		AddNode("book", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			kernel.OnCommit(ctx, func(context.Context, store.Tx) error { return nil })
			return kernel.Update(log.Set([]string{"booked"})), nil
		}).
		AddEdge(kernel.START, "book")

	// A checkpointer without transactions refuses OnCommit loudly.
	mem := must(t, g)
	if _, err := mem.Invoke(ctx, kernel.Thread("m"), kernel.Values()); err == nil {
		t.Fatal("OnCommit on the memory saver succeeded")
	}
}
