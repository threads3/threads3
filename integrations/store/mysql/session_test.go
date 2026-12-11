package mysql_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/x/serve"
)

func TestDurableSQLContractMySQL(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store {
		base := os.Getenv("THREADS3_MYSQL_DSN")
		if base == "" {
			t.Skip("THREADS3_MYSQL_DSN not set")
		}
		db, err := sql.Open("mysql", freshDB(t, base))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		st, err := log.NewSQL(db, log.MySQL, "test")
		if err != nil {
			t.Fatal(err)
		}
		return st
	})
}

func TestSQLRangeReaderMySQL(t *testing.T) {
	base := os.Getenv("THREADS3_MYSQL_DSN")
	if base == "" {
		t.Skip("THREADS3_MYSQL_DSN not set")
	}
	db, err := sql.Open("mysql", freshDB(t, base))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st, err := log.NewSQL(db, log.MySQL, "range-reader")
	if err != nil {
		t.Fatal(err)
	}
	testRangeReaderDialect(t, st)
}

func testRangeReaderDialect(t *testing.T, st log.Store) {
	t.Helper()
	ranged, ok := st.(log.RangeReader)
	if !ok {
		t.Fatal("SQL store does not implement RangeReader")
	}
	h, err := st.Create(t.Context(), log.Header{ID: "ranged"})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"one", "two"} {
		if _, err := h.Append(t.Context(), logtest.Msg("user", text)); err != nil {
			h.Close()
			t.Fatal(err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := ranged.ReadEntries(t.Context(), "ranged", 1, 1)
	if err != nil || len(entries) != 1 || entries[0].Seq != 1 {
		t.Fatalf("dialect ranged read: %+v, %v", entries, err)
	}
}

func TestSessionSQLContractMySQL(t *testing.T) {
	logtest.Run(t, func(t *testing.T) log.Store {
		base := os.Getenv("THREADS3_MYSQL_DSN")
		if base == "" {
			t.Skip("THREADS3_MYSQL_DSN not set")
		}
		db, err := sql.Open("mysql", freshDB(t, base))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		st, err := log.NewSQL(db, log.MySQL, "test")
		if err != nil {
			t.Fatal(err)
		}
		return st
	})
}

func TestSessionSQLAuditMigrationMySQL(t *testing.T) {
	base := os.Getenv("THREADS3_MYSQL_DSN")
	if base == "" {
		t.Skip("THREADS3_MYSQL_DSN not set")
	}
	db, err := sql.Open("mysql", freshDB(t, base))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, ddl := range []string{
		`CREATE TABLE kernel_sessions (scope VARCHAR(191) NOT NULL, id VARCHAR(191) NOT NULL, version BIGINT NOT NULL, created_ns BIGINT NOT NULL, updated_ns BIGINT NOT NULL, parent VARCHAR(191) NOT NULL DEFAULT '', forked_at VARCHAR(191) NOT NULL DEFAULT '', meta TEXT NOT NULL, PRIMARY KEY (scope, id)) ENGINE=InnoDB`,
		`CREATE TABLE kernel_session_entries (scope VARCHAR(191) NOT NULL, session_id VARCHAR(191) NOT NULL, seq BIGINT NOT NULL, id VARCHAR(191) NOT NULL, parent VARCHAR(191) NOT NULL, type VARCHAR(64) NOT NULL, time_ns BIGINT NOT NULL, data LONGTEXT NOT NULL, PRIMARY KEY (scope, session_id, seq), UNIQUE (scope, session_id, id)) ENGINE=InnoDB`,
		`CREATE TABLE kernel_leases (scope VARCHAR(191) NOT NULL, thread_id VARCHAR(191) NOT NULL, owner VARCHAR(191) NOT NULL, expires_ms BIGINT NOT NULL, PRIMARY KEY (scope, thread_id)) ENGINE=InnoDB`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := log.NewSQL(db, log.MySQL, "audit"); err != nil {
		t.Fatal(err)
	}
	var typ string
	if err := db.QueryRow(`SELECT COLUMN_TYPE FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='kernel_session_entries' AND column_name='prev_hash'`).Scan(&typ); err != nil {
		t.Fatal(err)
	}
	if typ == "" {
		t.Fatal("prev_hash was not added")
	}
}

func TestSQLQueueSmokeMySQL(t *testing.T) {
	base := os.Getenv("THREADS3_MYSQL_DSN")
	if base == "" {
		t.Skip("THREADS3_MYSQL_DSN not set")
	}
	db, err := sql.Open("mysql", freshDB(t, base))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "queue-smoke", serve.WithSQLQueueLeaseTTL(100*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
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
	// Exercise the ownership-checked release path on every SQL dialect. The
	// x/serve worker uses it when a distributed worker cannot construct the
	// leased agent yet; dialect-specific timestamp arithmetic must therefore be
	// covered by the database smoke tests rather than only by SQLite.
	if err := q.Enqueue(ctx, serve.Task{ID: "run-release", Agent: "tester", Thread: "thread1", Input: agent.Prompt("release")}); err != nil {
		t.Fatal(err)
	}
	releaseLease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	releasing, ok := releaseLease.(serve.ReleasingLease)
	if !ok {
		t.Fatalf("SQL lease does not implement ReleasingLease: %T", releaseLease)
	}
	if err := releasing.Release(ctx); err != nil {
		t.Fatal(err)
	}
	released, err := q.Run(ctx, "run-release")
	if err != nil {
		t.Fatal(err)
	}
	if released.Status != "queued" {
		t.Fatalf("released run %+v", released)
	}
}
