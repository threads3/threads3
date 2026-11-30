package mysql_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/session/sessiontest"
)

func TestSessionSQLContractMySQL(t *testing.T) {
	sessiontest.Run(t, func(t *testing.T) session.Store {
		base := os.Getenv("THREADS3_MYSQL_DSN")
		if base == "" {
			t.Skip("THREADS3_MYSQL_DSN not set")
		}
		db, err := sql.Open("mysql", freshDB(t, base))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		st, err := session.NewSQL(db, session.MySQL, "test")
		if err != nil {
			t.Fatal(err)
		}
		return st
	})
}
