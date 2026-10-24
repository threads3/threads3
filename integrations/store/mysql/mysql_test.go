package mysql_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/threads3/framework/integrations/store/mysql"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/store/storetest"
)

// MySQLStore opens a store in a fresh per-test database when
// THREADS3_MYSQL_DSN (a server DSN without a database, e.g.
// "root:pw@tcp(127.0.0.1:53306)/") is set — scripts/mysqltest.sh
// provides one. It is exported for the runtime suite via mysqltest.
func mysqlStore(t *testing.T) (*mysql.Store, string) {
	t.Helper()
	base := os.Getenv("THREADS3_MYSQL_DSN")
	if base == "" {
		t.Skip("THREADS3_MYSQL_DSN not set")
	}
	dsn := freshDB(t, base)
	st, err := mysql.Open(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st, dsn
}

func freshDB(t *testing.T, base string) string {
	t.Helper()
	admin, err := sql.Open("mysql", base)
	if err != nil {
		t.Fatal(err)
	}
	var b [6]byte
	rand.Read(b[:])
	name := "t3_" + hex.EncodeToString(b[:])
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		admin.Exec("DROP DATABASE " + name)
		admin.Close()
	})
	cfg, _ := gomysql.ParseDSN(base)
	cfg.DBName = name
	return cfg.FormatDSN()
}

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		st, _ := mysqlStore(t)
		return st
	})
}

func TestReopenAndRefuseNewer(t *testing.T) {
	st, dsn := mysqlStore(t)
	st.Close()
	st2, err := mysql.Open(context.Background(), dsn) // idempotent reopen
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	db, _ := sql.Open("mysql", dsn)
	defer db.Close()
	if _, err := db.Exec(`UPDATE meta SET schema_version = ? WHERE id = 1`, mysql.SchemaVersion+1); err != nil {
		t.Fatal(err)
	}
	if _, err := mysql.Open(context.Background(), dsn); schema.CodeOf(err) != schema.CodeVersionIncompatible {
		t.Fatalf("newer schema: %v", err)
	}
}

// TestCaseSensitiveIDs: ids differing only in case are distinct rows
// (utf8mb4_0900_bin), and trailing spaces are significant (NO PAD).
func TestCaseSensitiveIDs(t *testing.T) {
	st, _ := mysqlStore(t)
	ctx := context.Background()
	for _, id := range []string{"task_A", "task_a", "task_a "} {
		if err := st.Transact(ctx, func(tx store.Tx) error {
			_, err := tx.Tasks().Ensure(ctx, "s", id)
			return err
		}); err != nil {
			t.Fatalf("ensure %q: %v", id, err)
		}
	}
	var n int
	st.Read(ctx, func(tx store.Tx) error {
		for _, id := range []string{"task_A", "task_a", "task_a "} {
			if _, err := tx.Tasks().Get(ctx, "s", id); err == nil {
				n++
			}
		}
		return nil
	})
	if n != 3 {
		t.Fatalf("found %d distinct tasks, want 3", n)
	}
}

func TestAcquireGuard(t *testing.T) {
	st, dsn := mysqlStore(t)
	ctx := context.Background()
	release, lost, err := st.AcquireGuard(ctx, "threads3:test")
	if err != nil {
		t.Fatal(err)
	}
	other, err := mysql.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, _, err := other.AcquireGuard(ctx, "threads3:test"); schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("second guard: %v", err)
	}
	release()
	r2, _, err := other.AcquireGuard(ctx, "threads3:test")
	if err != nil {
		t.Fatalf("guard after release: %v", err)
	}
	r2()
	// Workspace paths exceed MySQL's 64-char lock-name limit.
	long := "threads3:/Users/someone/projects/a/very/long/workspace/path/that/exceeds/the/limit"
	r3, _, err := st.AcquireGuard(ctx, long)
	if err != nil {
		t.Fatalf("long guard name: %v", err)
	}
	if _, _, err := other.AcquireGuard(ctx, long); schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("long-name guard not exclusive: %v", err)
	}
	r3()
	select {
	case <-lost:
		// released guards may report lost; fine
	case <-time.After(10 * time.Millisecond):
	}
}
