package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/session/sessiontest"
)

// pgSessionStore supplies a session.Store in a dedicated per-test schema
// when THREADS3_PG_DSN is set (scripts/pgtest.sh provides it).
func pgSessionStore(t *testing.T) session.Store {
	t.Helper()
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	t.Cleanup(func() { db.Close() })
	st, err := session.NewSQL(db, session.Postgres, "test")
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// freshSchema creates a dedicated schema dropped at cleanup.
func freshSchema(t *testing.T, ctx context.Context, dsn string) string {
	t.Helper()
	schema := "t3s_" + func() string {
		var b [6]byte
		if _, err := rand.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(b[:])
	}()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
		admin.Close(context.Background())
	})
	return schema
}

func TestSessionSQLContractPostgres(t *testing.T) {
	sessiontest.Run(t, func(t *testing.T) session.Store {
		return pgSessionStore(t)
	})
}
