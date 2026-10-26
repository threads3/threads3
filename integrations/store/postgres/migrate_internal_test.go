package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/threads3/framework/store"
)

// A v4 database (runs has no output_json) gains the column on open; an
// existing run reads back with Output nil and a new run round-trips it.
func TestMigrateV4AddsRunOutput(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	var b [6]byte
	_, _ = rand.Read(b[:])
	sch := "t3_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+sch); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = admin.Exec(context.Background(), `DROP SCHEMA `+sch+` CASCADE`)
		admin.Close(context.Background())
	}()
	for v := 0; v < 4; v++ {
		for _, stmt := range migrations[v] {
			if _, err := admin.Exec(ctx, `SET search_path TO `+sch+`; `+stmt); err != nil {
				t.Fatalf("v%d ddl: %v", v+1, err)
			}
		}
	}
	if _, err := admin.Exec(ctx,
		`INSERT INTO `+sch+`.meta (id, coordinator_epoch, schema_version) VALUES (1, 0, 4)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx,
		`INSERT INTO `+sch+`.runs (scope, id, task_id, previous_run_id, status,
		  wait_reason, version, owner_epoch, turn, definition_json,
		  definition_digest, usage_json, result, error_code, error_message,
		  cancel_requested, active_time_ns, context_start_seq,
		  parent_run_id, parent_call_id,
		  created_at, updated_at, finished_at)
		 VALUES ('s','r1','t1','','succeeded','',1,0,0,'{}','dg','{"known":true}',
		 'ok','','',false,0,0,'','',
		 now(), now(), now())`); err != nil {
		t.Fatal(err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = sch
	st, err := OpenConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	defer st.Close()
	r, err := st.ReadRun(ctx, "s", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Output) != 0 {
		t.Fatalf("v4 row should read Output nil, got %s", r.Output)
	}
	err = st.Transact(ctx, func(tx store.Tx) error {
		rec := store.RunRecord{Scope: "s", ID: "r2", TaskID: "t2", Status: store.RunSucceeded,
			Version: 1, Output: json.RawMessage(`{"category":"技术","urgency":4}`)}
		return tx.Runs().Create(ctx, &rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	r, _ = st.ReadRun(ctx, "s", "r2")
	var got, want any
	if json.Unmarshal(r.Output, &got) != nil ||
		json.Unmarshal(json.RawMessage(`{"category":"技术","urgency":4}`), &want) != nil ||
		!reflect.DeepEqual(got, want) {
		t.Fatalf("output: %s", r.Output)
	}
}
