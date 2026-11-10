package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// TestMigrateV1 builds a v1 database by hand, inserts a run, then opens
// it with the current code: v2 must apply in one transaction, the row
// must survive, and schema_version must be 2.
func TestMigrateV1(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schemaDDLv1); err != nil {
		t.Fatalf("v1 ddl: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 3, 1)`); err != nil {
		t.Fatalf("meta: %v", err)
	}
	// v1 runs columns (no active_time_ns).
	if _, err := db.Exec(
		`INSERT INTO runs (scope, id, task_id, previous_run_id, status,
		  wait_reason, version, owner_epoch, turn, definition_json,
		  definition_digest, usage_json, result, error_code, error_message,
		  cancel_requested, created_at, updated_at, finished_at)
		 VALUES ('s','r1','t1','','succeeded','',2,0,3,'{}','dg','{"known":true}',
		 'the-result','','',0,'2024-01-01T00:00:00Z','2024-01-01T00:00:01Z',
		 '2024-01-01T00:00:02Z')`); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(path)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.Transact(ctx, func(tx store.Tx) error {
		v, err := tx.Meta().SchemaVersion(ctx)
		if err != nil {
			return err
		}
		if v != SchemaVersion {
			t.Fatalf("schema_version = %d, want %d", v, SchemaVersion)
		}
		epoch, err := tx.Meta().Epoch(ctx)
		if err != nil {
			return err
		}
		if epoch != 3 {
			t.Fatalf("epoch = %d, want 3 (data preserved)", epoch)
		}
		run, err := tx.Runs().Get(ctx, "s", "r1")
		if err != nil {
			return err
		}
		if run.Result != "the-result" || run.Turn != 3 {
			t.Fatalf("run data lost: %+v", run)
		}
		if run.ActiveTime != 0 {
			t.Fatalf("ActiveTime = %s, want 0 for migrated row", run.ActiveTime)
		}
		if run.ContextStartSeq != 0 {
			t.Fatalf("ContextStartSeq = %d, want 0 for migrated row",
				run.ContextStartSeq)
		}
		// v3 tables are usable after migration.
		if err := tx.BlobRefs().Register(ctx, "s", "r1",
			"blob:sha256:"+"00"); err != nil {
			return err
		}
		if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{
			Scope: "s", RunID: "r1", Turn: 1, Kind: "model",
			Model: "fake/fake", StrategyVersion: "v1",
			CreatedAt: time.Now(),
		}); err != nil {
			return err
		}
		mans, err := tx.Manifests().ListByRun(ctx, "s", "r1")
		if err != nil || len(mans) != 1 {
			t.Fatalf("manifests: %v %d", err, len(mans))
		}
		ok, err := tx.BlobRefs().HasForTask(ctx, "s", "r1", "blob:sha256:"+"00")
		if err != nil || !ok {
			t.Fatalf("HasForTask: %v %v", ok, err)
		}
		// v4 additions: parent lineage columns and the resources table.
		if run.ParentRunID != "" || run.ParentCallID != "" {
			t.Fatalf("parent fields should default empty: %+v", run)
		}
		if err := tx.Resources().Insert(ctx, &store.ResourceRecord{
			Scope: "s", ID: "p1", RunID: "r1", TaskID: "t1",
			Kind: store.ResourceProcess, Status: store.ResourceRunning,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}); err != nil {
			return err
		}
		recs, err := tx.Resources().ListByRun(ctx, "s", "r1", nil)
		if err != nil || len(recs) != 1 {
			t.Fatalf("resources: %v %+v", err, recs)
		}
		kids, err := tx.Runs().ListChildren(ctx, "s", "r1")
		if err != nil || len(kids) != 0 {
			t.Fatalf("ListChildren: %v %+v", err, kids)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

// TestMigrateV2toV3 builds a v2 database (v1 DDL + v2 migration),
// inserts data, then opens it: v3 must apply transactionally and the
// existing rows survive.
func TestMigrateV2toV3(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schemaDDLv1); err != nil {
		t.Fatalf("v1 ddl: %v", err)
	}
	for _, stmt := range migrations[1] {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("v2 ddl: %v", err)
		}
	}
	if _, err := db.Exec(
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 5, 2)`); err != nil {
		t.Fatalf("meta: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO runs (scope, id, task_id, previous_run_id, status,
		  wait_reason, version, owner_epoch, turn, definition_json,
		  definition_digest, usage_json, active_time_ns, result, error_code,
		  error_message, cancel_requested, created_at, updated_at, finished_at)
		 VALUES ('s','r2','t2','','succeeded','',2,0,3,'{}','dg','{"known":true}',
		 1234,'res','','',0,'2024-01-01T00:00:00Z','2024-01-01T00:00:01Z',
		 '2024-01-01T00:00:02Z')`); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(path)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.Transact(ctx, func(tx store.Tx) error {
		v, err := tx.Meta().SchemaVersion(ctx)
		if err != nil {
			return err
		}
		if v != SchemaVersion {
			t.Fatalf("schema_version = %d, want %d", v, SchemaVersion)
		}
		run, err := tx.Runs().Get(ctx, "s", "r2")
		if err != nil {
			return err
		}
		if run.Result != "res" || run.ActiveTime != 1234 {
			t.Fatalf("v2 data lost: %+v", run)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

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

// A v6 database (runs has no output_json) gains the column on open; an
// existing run reads back with Output nil.
func TestMigrateV6AddsRunOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v6.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations[:6] {
		for _, stmt := range m {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("v6 ddl: %v", err)
			}
		}
	}
	if _, err := db.Exec(
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 3, 6)`); err != nil {
		t.Fatalf("meta: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO runs (scope, id, task_id, previous_run_id, status,
		  wait_reason, version, owner_epoch, turn, definition_json,
		  definition_digest, usage_json, active_time_ns, result, error_code,
		  error_message, cancel_requested, context_start_seq,
		  created_at, updated_at, finished_at, parent_run_id, parent_call_id)
		 VALUES ('s','r1','t1','','succeeded','',1,0,0,'{}','dg','{"known":true}',
		 0,'ok','','',0,0,'2024-01-01T00:00:00Z','2024-01-01T00:00:01Z',
		 '2024-01-01T00:00:02Z','','')`); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := Open(path)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	defer st.Close()
	r, err := st.ReadRun(context.Background(), "s", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Output) != 0 {
		t.Fatalf("v6 row should read Output nil, got %s", r.Output)
	}
	// a new run with output round-trips through the migrated schema
	err = st.Transact(context.Background(), func(tx store.Tx) error {
		rec := store.RunRecord{Scope: "s", ID: "r2", TaskID: "t2", Status: store.RunSucceeded,
			Version: 1, Output: json.RawMessage(`{"category":"技术","urgency":4}`)}
		return tx.Runs().Create(context.Background(), &rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	r, _ = st.ReadRun(context.Background(), "s", "r2")
	if string(r.Output) != `{"category":"技术","urgency":4}` {
		t.Fatalf("output: %s", r.Output)
	}
}
