package mysql_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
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

// TestSessionSQLAgentkitEndToEndMySQL is the PG test's MySQL twin: a
// sloop thread on the real database, continued from a fresh store
// instance (cross-process lease re-acquisition and replay) — the dialect
// matrix's end-to-end leg the sqlite suite already covers.
func TestSessionSQLAgentkitEndToEndMySQL(t *testing.T) {
	base := os.Getenv("THREADS3_MYSQL_DSN")
	if base == "" {
		t.Skip("THREADS3_MYSQL_DSN not set")
	}
	ctx := context.Background()
	db, err := sql.Open("mysql", freshDB(t, base))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mk := func() log.Store {
		st, err := log.NewSQL(db, log.MySQL, "agents")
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
	hr, err := st.Open(ctx, agentkit.SessionID("th1"), log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := log.Load(ctx, hr)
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
