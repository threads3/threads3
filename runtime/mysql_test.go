package runtime_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/threads3/framework/integrations/store/mysql"
	"github.com/threads3/framework/store"
)

// mysqlTestStore opens a MySQL store in a fresh database (THREADS3_MYSQL_DSN
// names the server; scripts/mysqltest.sh provides it).
func mysqlTestStore(t *testing.T, base string) store.Store {
	t.Helper()
	admin, err := sql.Open("mysql", base)
	if err != nil {
		t.Fatal(err)
	}
	var b [6]byte
	rand.Read(b[:])
	name := "t3r_" + hex.EncodeToString(b[:])
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, _ := gomysql.ParseDSN(base)
	cfg.DBName = name
	st, err := mysql.Open(context.Background(), cfg.FormatDSN())
	if err != nil {
		t.Fatalf("open mysql store: %v", err)
	}
	t.Cleanup(func() {
		st.Close()
		admin.Exec("DROP DATABASE " + name)
		admin.Close()
	})
	return st
}
