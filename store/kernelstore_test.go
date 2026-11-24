package store_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/store"
)

type stubStore struct {
	store.Store
	transacted, read, closed bool
}

type stubTx struct {
	store.Tx
	k store.KernelTx
}

func (s stubTx) Kernel() store.KernelTx { return s.k }

func (s *stubStore) Transact(_ context.Context, fn func(store.Tx) error) error {
	s.transacted = true
	return fn(stubTx{})
}

func (s *stubStore) Read(_ context.Context, fn func(store.Tx) error) error {
	s.read = true
	return fn(stubTx{})
}

func (s *stubStore) Close() error { s.closed = true; return nil }

func TestKernelStoreOf(t *testing.T) {
	if store.KernelStoreOf(nil) != nil {
		t.Fatal("nil store must adapt to nil")
	}
	st := &stubStore{}
	ks := store.KernelStoreOf(st)
	ctx := context.Background()
	if err := ks.TransactKernel(ctx, func(store.KernelTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ks.ReadKernel(ctx, func(store.KernelTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ks.Close(); err != nil {
		t.Fatal(err)
	}
	if !st.transacted || !st.read || !st.closed {
		t.Fatalf("expected transact/read/close delegation, got %+v", st)
	}
}
