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

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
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

// TestSessionSQLAgentkitEndToEndPostgres runs a sloop thread on the real
// database and continues it from a fresh store instance — the cross-
// process shape (lease re-acquisition, replay from the log alone) that
// the sqlite suite covers but the PG dialect never did end to end.
func TestSessionSQLAgentkitEndToEndPostgres(t *testing.T) {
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
	mk := func() session.Store {
		st, err := session.NewSQL(db, session.Postgres, "agents")
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	st := mk()
	a, err := agentkit.New(fake.Script(fake.Reply("first answer"), fake.Reply("second answer")),
		agentkit.WithSessionStore(st))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "th1", agentkit.Prompt("question one"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "first answer" {
		t.Fatalf("reply %q", res.Text())
	}
	hr, err := st.Open(ctx, agentkit.SessionID("th1"), session.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := session.Load(ctx, hr)
	if err != nil {
		t.Fatal(err)
	}
	hr.Close()
	if len(loaded.Messages) != 2 || agentkit.TextOf(loaded.Messages[1]) != "first answer" {
		t.Fatalf("session view %d messages", len(loaded.Messages))
	}
	a2, err := agentkit.New(fake.Script(fake.Reply("second answer")),
		agentkit.WithSessionStore(mk()))
	if err != nil {
		t.Fatal(err)
	}
	res, err = a2.Invoke(ctx, "th1", agentkit.Prompt("question two"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "second answer" {
		t.Fatalf("continued reply %q", res.Text())
	}
}
