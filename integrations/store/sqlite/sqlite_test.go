package sqlite

import (
	"path/filepath"
	"testing"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/store/storetest"
)

func tempStore(t *testing.T) store.Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return tempStore(t) })
}

func TestReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	err = s1.Transact(t.Context(), func(tx store.Tx) error {
		e, err := tx.Meta().NextEpoch(t.Context())
		if err != nil || e != 1 {
			t.Fatalf("epoch: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("transact: %v", err)
	}
	s1.Close()

	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	var epoch int64
	err = s2.Transact(t.Context(), func(tx store.Tx) error {
		var e error
		epoch, e = tx.Meta().Epoch(t.Context())
		return e
	})
	if err != nil || epoch != 1 {
		t.Fatalf("epoch after reopen = %d %v", epoch, err)
	}
}

func TestNewerSchemaRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	err = s1.Transact(t.Context(), func(tx store.Tx) error {
		// Simulate a database created by a newer binary.
		_, e := tx.Meta().NextEpoch(t.Context())
		return e
	})
	if err != nil {
		t.Fatalf("transact: %v", err)
	}
	s1.Close()
	// Bump schema_version directly.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	db := s2.Writer()
	if _, err := db.Exec(`UPDATE meta SET schema_version = schema_version + 100`); err != nil {
		t.Fatalf("bump: %v", err)
	}
	s2.Close()

	_, err = Open(path)
	if schema.CodeOf(err) != schema.CodeVersionIncompatible {
		t.Fatalf("expected version_incompatible, got %v", err)
	}
}
