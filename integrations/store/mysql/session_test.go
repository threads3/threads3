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
}
