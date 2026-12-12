package log

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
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

// blockingSchemaConn makes the first schema statement wait for its caller
// context. A non-contextual constructor would use context.Background and hang
// forever here; NewSQLContext must propagate the startup deadline instead.
type blockingSchemaDriver struct{}

type blockingSchemaConn struct{ mode string }

func init() {
	sql.Register("threads3-blocking-schema", blockingSchemaDriver{})
}

func (blockingSchemaDriver) Open(name string) (driver.Conn, error) {
	return blockingSchemaConn{mode: name}, nil
}
func (blockingSchemaConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("blocking schema driver does not prepare statements")
}
func (blockingSchemaConn) Close() error { return nil }
func (blockingSchemaConn) Begin() (driver.Tx, error) {
	return nil, errors.New("blocking schema driver does not begin transactions")
}
func (c blockingSchemaConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	if c.mode == "block-query" {
		return driver.RowsAffected(1), nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (blockingSchemaConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestNewSQLContextCancellationUnblocksAuditProbe covers the second half of
// schema initialization. CREATE TABLE can succeed while the information_schema
// compatibility probe waits on the same network/database stall; construction
// must still observe the caller deadline rather than only cancelling DDL.
func TestNewSQLContextCancellationUnblocksAuditProbe(t *testing.T) {
	db, err := sql.Open("threads3-blocking-schema", "block-query")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = NewSQLContext(ctx, db, Postgres, "cancel-audit-probe")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("audit schema probe error = %v", err)
	}
}

// TestNewSQLContextCancellationUnblocksSchema reproduces the network-startup
// failure mode behind the context-aware constructor: CREATE TABLE is accepted
// by the driver but never completes because a schema lock or stalled network
// connection prevents an answer. Startup cancellation must unblock the
// constructor rather than requiring the process owner to abandon a goroutine.
func TestNewSQLContextCancellationUnblocksSchema(t *testing.T) {
	db, err := sql.Open("threads3-blocking-schema", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err = NewSQLContext(ctx, db, Postgres, "cancel-schema")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("schema constructor error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("schema constructor ignored cancellation for %s", elapsed)
	}
}
