package session

import (
	"strings"
	"testing"
)

// PostgreSQL placeholders rebind ? to $n in order; other dialects pass through.
func TestSQLRebind(t *testing.T) {
	pg := &SQLStore{pg: true}
	if got := pg.q(`SELECT a FROM t WHERE x=? AND y=?`); got != `SELECT a FROM t WHERE x=$1 AND y=$2` {
		t.Fatalf("pg rebind: %q", got)
	}
	for _, d := range []SQLDialect{SQLite, MySQL} {
		for _, ddl := range SQLDDL(d) {
			if strings.Contains(ddl, "$") {
				t.Fatalf("dialect %v ddl has pg placeholder: %s", d, ddl)
			}
		}
	}
	if len(SQLDDL(Postgres)) != len(SQLDDL(SQLite)) || len(SQLDDL(MySQL)) != 3 {
		t.Fatal("every dialect gets the same three tables")
	}
	if !strings.Contains(SQLDDL(MySQL)[0], "VARCHAR(191)") {
		t.Fatal("mysql keys need bounded varchar for index limits")
	}
}
