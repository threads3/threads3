package postgres_test

import (
	"context"
	"os"
	"testing"

	"github.com/threads3/threads3/integrations/store/postgres"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// The store's database/sql bridge feeds log.NewSQL over the same
// pool as the engine's tables: basic write/read roundtrip through the
// bridge (the full session contract runs in TestSessionSQLContractPostgres).
func TestSQLDBSessionBridge(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	st, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db, dialect := st.SQLDB()
	if db == nil || dialect != log.Postgres {
		t.Fatalf("SQLDB: %v %v", db, dialect)
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	ss, err := log.NewSQL(db, dialect, "bridge-test")
	if err != nil {
		t.Fatal(err)
	}
	h, err := ss.Create(ctx, log.Header{ID: "bridge-smoke"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(ctx, log.Message.MustNew(schema.Message{ID: "m1", Role: schema.RoleUser})); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	defer ss.Delete(ctx, "bridge-smoke")
	r, err := ss.Open(ctx, "bridge-smoke", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	es, err := r.Read(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 1 {
		t.Fatalf("entries: %d", len(es))
	}
}
