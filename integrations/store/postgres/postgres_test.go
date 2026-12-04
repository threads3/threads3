package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/threads3/threads3/integrations/store/postgres"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/store/storetest"
)

// pgStore supplies a fresh store in a dedicated per-test schema when
// THREADS3_PG_DSN is set (scripts/pgtest.sh provides it). It returns the
// schema-scoped DSN alongside so tests can reopen the same database.
func pgStore(t *testing.T) (store.Store, string) {
	t.Helper()
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	schema := "t3_" + hex.EncodeToString(b[:])

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(),
			`DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
		admin.Close(context.Background())
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	// Reopen with OpenConfig: ConnString() does not serialize runtime
	// params back, so a plain Open would silently land in public.
	st, err := postgres.OpenConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open pg store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	// For reopen tests: encode search_path via options on the DSN.
	// ConnString does not serialize RuntimeParams, and a hand-built DSN
	// must carry the password and quote every value.
	pgval := func(s string) string {
		if s != "" && !strings.ContainsAny(s, " '"+string('\\')) {
			return s
		}
		return "'" + strings.ReplaceAll(strings.ReplaceAll(s, "\\", "\\\\"), "'", "\\'") + "'"
	}
	scopedDSN := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable options='-c search_path=%s'",
		pgval(cfg.ConnConfig.Host), cfg.ConnConfig.Port, pgval(cfg.ConnConfig.User),
		pgval(cfg.ConnConfig.Password), pgval(cfg.ConnConfig.Database), schema)
	return st, scopedDSN
}

func TestContract(t *testing.T) {
	if os.Getenv("THREADS3_PG_DSN") == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	storetest.Run(t, func(t *testing.T) store.Store {
		st, _ := pgStore(t)
		return st
	})
}

// TestMigrateFromEmpty verifies a fresh database gets stamped at the
// current schema version.
func TestMigrateFromEmpty(t *testing.T) {
	st, _ := pgStore(t)
	var v int
	err := st.Transact(context.Background(), func(tx store.Tx) error {
		var err error
		v, err = tx.Meta().SchemaVersion(context.Background())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if v != postgres.SchemaVersion {
		t.Fatalf("schema_version = %d, want %d", v, postgres.SchemaVersion)
	}
}

// TestRefuseNewer verifies a newer-stamped database is rejected.
func TestRefuseNewer(t *testing.T) {
	_, dsn := pgStore(t)
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(context.Background(),
		`UPDATE meta SET schema_version = $1 WHERE id = 1`,
		postgres.SchemaVersion+10); err != nil {
		t.Fatal(err)
	}
	// The original pool caches nothing; a fresh Open must refuse.
	if _, err := postgres.Open(context.Background(), dsn); err == nil {
		t.Fatal("open newer: no error, want version_incompatible")
	} else if schema.CodeOf(err) != schema.CodeVersionIncompatible {
		t.Fatalf("open newer: %v, want version_incompatible", err)
	}
}

// TestAcquireGuard covers the advisory-lock coordinator guard: one
// holder, a conflicting second acquire, then release and re-acquire.
func TestAcquireGuard(t *testing.T) {
	st, _ := pgStore(t)
	pgs, ok := st.(*postgres.Store)
	if !ok {
		t.Fatal("not a postgres store")
	}

	inst := "threads3-test-guard-" + hex.EncodeToString(mustRand(t))
	release, lost, err := pgs.AcquireGuard(context.Background(), inst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if _, _, err := pgs.AcquireGuard(context.Background(), inst); err == nil {
		t.Fatal("second acquire succeeded while held")
	} else if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("second acquire: %v, want state_conflict", err)
	}
	release()
	release2, _, err := pgs.AcquireGuard(context.Background(), inst)
	if err != nil {
		t.Fatalf("re-acquire: %v", err)
	}
	select {
	case <-lost:
		t.Fatal("lost closed while first hold was clean")
	case <-time.After(10 * time.Millisecond):
	}
	release2()
	release2() // idempotent: a second release must not touch the returned conn
}

func mustRand(t *testing.T) []byte {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return b[:]
}
