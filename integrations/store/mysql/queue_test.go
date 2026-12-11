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
