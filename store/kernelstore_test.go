package store_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/integrations/store/sqlite"
	"github.com/threads3/threads3/store"
)

func TestKernelStoreOf(t *testing.T) {
	if store.KernelStoreOf(nil) != nil {
		t.Fatal("nil store must adapt to nil")
	}
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "k.db"))
	if err != nil {
		t.Fatal(err)
	}
	ks := store.KernelStoreOf(st)
	defer ks.Close()

	ctx := context.Background()
	err = ks.TransactKernel(ctx, func(ktx store.KernelTx) error {
		return ktx.PutCheckpoint(ctx, &store.KernelCheckpointRecord{
			Scope:    "s1",
			ThreadID: "t1",
			ID:       "cp1",
			Body:     []byte(`{"id":"cp1"}`),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	var got store.KernelCheckpointRecord
	err = ks.ReadKernel(ctx, func(ktx store.KernelTx) (err error) {
		got, err = ktx.GetCheckpoint(ctx, "s1", "t1", "cp1")
		return err
	})
	if err != nil || got.ID != "cp1" {
		t.Fatalf("ReadKernel: %v %+v", err, got)
	}
}
