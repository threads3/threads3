package mysql_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/x/serve"
)

// TestSQLQueueScopeComparisonExact reproduces MySQL's default case-insensitive
// database collation against the serve queue tables. Scope is an isolation
// boundary, not a display label: Scope and scope must never share rows merely
// because the database was created with an ai_ci collation.
func TestSQLQueueScopeComparisonExact(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	upper, err := serve.NewSQLQueue(db, log.MySQL, "Scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer upper.Close()
	lower, err := serve.NewSQLQueue(db, log.MySQL, "scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer lower.Close()
	if err := upper.Enqueue(ctx, serve.Task{ID: "run-scope", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	runs, err := lower.Runs(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("lowercase scope listed uppercase rows: %+v", runs)
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	lease, err := lower.Dequeue(short)
	if err == nil {
		_ = lease.Done(context.Background())
		t.Fatal("lowercase scope dequeued uppercase-scope work")
	}
	lease, err = upper.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().ID != "run-scope" {
		t.Fatalf("uppercase scope dequeued %+v", lease.Task())
	}
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueueLegacyMySQLNonASCIIScope reproduces a pre-existing queue table
// created with a non-UTF8 latin1 collation. The scope café is representable
// there, so admission succeeds; a byte-wise comparison against the UTF-8
// connection spelling must not strand that row from its own worker.
func TestSQLQueueLegacyMySQLNonASCIIScope(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	legacy := []string{
		`CREATE TABLE serve_queue (
    scope VARCHAR(191) NOT NULL,
    id VARCHAR(191) NOT NULL,
    agent VARCHAR(191) NOT NULL,
    thread_id VARCHAR(191) NOT NULL,
    input LONGTEXT NOT NULL,
    enqueued_ms BIGINT NOT NULL,
    owner VARCHAR(191) NOT NULL DEFAULT '',
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    attempts BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (scope, id),
    KEY serve_queue_ready (scope, lease_until_ms, enqueued_ms, id)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci`,
		`CREATE TABLE serve_runs (
    scope VARCHAR(191) NOT NULL,
    id VARCHAR(191) NOT NULL,
    agent VARCHAR(191) NOT NULL,
    thread_id VARCHAR(191) NOT NULL,
    run_status VARCHAR(191) NOT NULL,
    run_result LONGTEXT,
    run_error LONGTEXT,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, id)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci`,
	}
	for _, ddl := range legacy {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "café", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run-cafe", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	lease, err := q.Dequeue(short)
	if err != nil {
		t.Fatalf("non-ASCII scope could not dequeue its own row: %v", err)
	}
	if lease.Task().ID != "run-cafe" {
		t.Fatalf("dequeued %+v", lease.Task())
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}
