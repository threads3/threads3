package serve

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/threads3/threads3/log"
)

// blockingQueueConn makes every queue DDL statement wait for its caller
// context. It is a driver-level regression harness for a schema lock or a
// network connection that accepts but never answers; no real database is
// needed to prove whether database/sql receives the startup deadline.
type blockingQueueDriver struct{}

type blockingQueueConn struct{}

func init() {
	sql.Register("threads3-blocking-queue-schema", blockingQueueDriver{})
}

func (blockingQueueDriver) Open(string) (driver.Conn, error) { return blockingQueueConn{}, nil }
func (blockingQueueConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("blocking queue driver does not prepare statements")
}
func (blockingQueueConn) Close() error { return nil }
func (blockingQueueConn) Begin() (driver.Tx, error) {
	return nil, errors.New("blocking queue driver does not begin transactions")
}
func (blockingQueueConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestNewSQLQueueContextCancellationUnblocksSchema reproduces the startup
// hang that motivated the context-aware constructor: schema creation inside
// NewSQLQueue must end with the caller's network startup deadline rather than
// outlive it on context.Background.
func TestNewSQLQueueContextCancellationUnblocksSchema(t *testing.T) {
	db, err := sql.Open("threads3-blocking-queue-schema", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err = NewSQLQueueContext(ctx, db, log.Postgres, "cancel-schema")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queue schema constructor error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("queue schema constructor ignored cancellation for %s", elapsed)
	}
}
