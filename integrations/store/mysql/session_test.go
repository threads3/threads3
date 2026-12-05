package mysql_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/threads3/threads3/durable/durabletest"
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
