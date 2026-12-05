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
	k store.KVTx
}

func (s stubTx) KV() store.KVTx { return s.k }

func (s *stubStore) Transact(_ context.Context, fn func(store.Tx) error) error {
	s.transacted = true
	return fn(stubTx{})
}

func (s *stubStore) Read(_ context.Context, fn func(store.Tx) error) error {
	s.read = true
	return fn(stubTx{})
}

func (s *stubStore) Close() error { s.closed = true; return nil }

func TestKVStoreOf(t *testing.T) {
	if store.KVStoreOf(nil) != nil {
		t.Fatal("nil store must adapt to nil")
	}
	st := &stubStore{}
	ks := store.KVStoreOf(st)
	ctx := context.Background()
	if err := ks.TransactKV(ctx, func(store.KVTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ks.ReadKV(ctx, func(store.KVTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ks.Close(); err != nil {
		t.Fatal(err)
	}
	if !st.transacted || !st.read || !st.closed {
		t.Fatalf("expected transact/read/close delegation, got %+v", st)
	}
}
