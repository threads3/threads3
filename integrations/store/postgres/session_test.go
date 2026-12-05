package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/x/serve"
)

// pgSessionStore supplies a log.Store in a dedicated per-test schema
// when THREADS3_PG_DSN is set (scripts/pgtest.sh provides it).
func pgSessionStore(t *testing.T) log.Store {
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
	st, err := log.NewSQL(db, log.Postgres, "test")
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

func TestDurableSQLContractPostgres(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store {
		return pgSessionStore(t)
	})
}

func TestSessionSQLContractPostgres(t *testing.T) {
	logtest.Run(t, func(t *testing.T) log.Store {
		return pgSessionStore(t)
	})
}

func TestSQLQueueSmokePostgres(t *testing.T) {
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
	defer db.Close()
	q, err := serve.NewSQLQueue(db, log.Postgres, "queue-smoke", serve.WithSQLQueueLeaseTTL(100*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run1", Agent: "tester", Thread: "thread1", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().Input.Messages[0].Content[0].Text != "hello" {
		t.Fatalf("input roundtrip %+v", lease.Task().Input)
	}
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	if err := q.CancelTask(ctx, "run1"); err != nil {
		t.Fatal(err)
	}
}
