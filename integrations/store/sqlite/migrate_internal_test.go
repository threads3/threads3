package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/kernel/kvstore/storekv"
	"github.com/threads3/framework/schema"
)

// TestRefuseNewerSchema ensures a newer-than-supported DB is rejected.
func TestRefuseNewerSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Writer().Exec(
		`UPDATE meta SET schema_version = ? WHERE id = 1`, SchemaVersion+10); err != nil {
		t.Fatal(err)
	}
	st.Close()

	if _, err := Open(path); schema.CodeOf(err) != schema.CodeVersionIncompatible {
		t.Fatalf("open newer: %v, want version_incompatible", err)
	}
}

// A v1 database (before kvstore TTL) upgrades in place: its items keep
// living forever and new ones can expire.
func TestUpgradeFromV1(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range migrations[0] {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 0, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms) VALUES ('s','ns','k','{"a":1}','','null',1,1)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	kv := storekv.New(st, "s", nil)
	if it, err := kv.Get(ctx, []string{"ns"}, "k"); err != nil || !it.ExpiresAt.IsZero() {
		t.Fatalf("old item: %+v %v", it, err)
	}
	if err := kv.Put(ctx, []string{"ns"}, "t", map[string]any{"b": 2}, kvstore.TTL(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if it, err := kv.Get(ctx, []string{"ns"}, "t"); err != nil || it.ExpiresAt.IsZero() {
		t.Fatalf("ttl item: %+v %v", it, err)
	}
}
