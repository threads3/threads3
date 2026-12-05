package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/schema"
)

// openSessionDB opens a SQLite database the way log.NewSQL expects
// (WAL, one writer).
func openSessionDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "sessions.db")+
		"?_pragma=busy_timeout(5000)&_pragma=synchronous(FULL)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestDurableSQLContract(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store {
		st, err := log.NewSQL(openSessionDB(t), log.SQLite, "test")
		if err != nil {
			t.Fatal(err)
		}
		return st
	})
}

func TestSessionSQLContract(t *testing.T) {
	logtest.Run(t, func(t *testing.T) log.Store {
		st, err := log.NewSQL(openSessionDB(t), log.SQLite, "test")
		if err != nil {
			t.Fatal(err)
		}
		return st
	})
}

// Two stores on one database are two processes: a second writer is
// refused while the first holds the lease, the renewal keeps it held,
// and a write handle whose lease was taken over never commits again.
func TestSessionSQLOwnershipAcrossProcesses(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	ttl := 150 * time.Millisecond
	mk := func() log.Store {
		st, err := log.NewSQL(db, log.SQLite, "test", log.WithSQLLeaseTTL(ttl))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	a, b := mk(), mk()
	ha, err := a.Create(ctx, log.Header{ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	defer ha.Close()
	if _, err := b.Open(ctx, "s1", log.ReadWrite); !errors.Is(err, log.ErrAlreadyOwned) {
		t.Fatalf("second writer: %v, want ErrAlreadyOwned", err)
	}
	// renewal keeps the lease held past its original expiry. Wait for the
	// renewal itself rather than a wall-clock multiple of the TTL: under a
	// loaded race runner the holder may legitimately be stalled long enough
	// for the first lease to expire.
	var initial, renewed int64
	if err := db.QueryRow(`SELECT expires_ms FROM kernel_leases WHERE scope='test' AND thread_id='s1'`).Scan(&initial); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for renewed <= initial && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		if err := db.QueryRow(`SELECT expires_ms FROM kernel_leases WHERE scope='test' AND thread_id='s1'`).Scan(&renewed); err != nil {
			t.Fatal(err)
		}
	}
	if renewed <= initial {
		t.Fatalf("lease was not renewed: initial %d renewed %d", initial, renewed)
	}
	if _, err := b.Open(ctx, "s1", log.ReadWrite); !errors.Is(err, log.ErrAlreadyOwned) {
		t.Fatalf("after renewal: %v, want ErrAlreadyOwned", err)
	}
	if _, err := ha.Append(ctx, logtest.Msg(schema.RoleUser, "hi")); err != nil {
		t.Fatal(err)
	}

	// simulate a takeover: another owner holds the lease (unexpired)
	if _, err := db.Exec(`UPDATE kernel_leases SET owner='other', expires_ms=? WHERE scope='test' AND thread_id='s1'`,
		time.Now().Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	// the stalled holder's append must not commit — not now, not ever
	if _, err := ha.Append(ctx, logtest.Msg(schema.RoleUser, "stale")); !errors.Is(err, log.ErrOwnershipLost) {
		t.Fatalf("stale append: %v, want ErrOwnershipLost", err)
	}
	if err := ha.Flush(ctx); !errors.Is(err, log.ErrOwnershipLost) {
		t.Fatalf("stale flush: %v, want ErrOwnershipLost", err)
	}
	es, err := log.All(ctx, ha)
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 1 {
		t.Fatalf("entries: %d, want 1 (the stale append committed!)", len(es))
	}
}

// An expired lease of a crashed holder no longer blocks the log.
func TestSessionSQLExpiredLeaseTakesOver(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "test")
	if err != nil {
		t.Fatal(err)
	}
	h, err := st.Create(ctx, log.Header{ID: "s3"})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	// a crashed owner left a lease that has since expired
	if _, err := db.Exec(`INSERT INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES ('test','s3','crashed',?)`,
		time.Now().Add(-time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	h2, err := st.Open(ctx, "s3", log.ReadWrite)
	if err != nil {
		t.Fatalf("expired lease blocks reopening: %v", err)
	}
	h2.Close()
	// an unexpired one does
	if _, err := db.Exec(`INSERT OR REPLACE INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES ('test','s3','crashed',?)`,
		time.Now().Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Open(ctx, "s3", log.ReadWrite); !errors.Is(err, log.ErrAlreadyOwned) {
		t.Fatalf("live lease: %v, want ErrAlreadyOwned", err)
	}
}

// A read-only handle observes appends of the writer without reopening.
func TestSessionSQLReadersRefresh(t *testing.T) {
	ctx := context.Background()
	st, err := log.NewSQL(openSessionDB(t), log.SQLite, "test")
	if err != nil {
		t.Fatal(err)
	}
	hw, err := st.Create(ctx, log.Header{ID: "s2"})
	if err != nil {
		t.Fatal(err)
	}
	defer hw.Close()
	hr, err := st.Open(ctx, "s2", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer hr.Close()
	if _, err := hw.Append(ctx, logtest.Msg(schema.RoleUser, "one")); err != nil {
		t.Fatal(err)
	}
	es, err := log.All(ctx, hr)
	if err != nil || len(es) != 1 {
		t.Fatalf("reader sees %d entries %v, want 1", len(es), err)
	}
	if _, err := hw.Append(ctx, logtest.Msg(schema.RoleUser, "two")); err != nil {
		t.Fatal(err)
	}
	es, err = log.All(ctx, hr)
	if err != nil || len(es) != 2 {
		t.Fatalf("reader sees %d entries %v, want 2", len(es), err)
	}
}

// An agentkit thread running on the SQL store end to end: the session
// log is the thread's only state, so a fresh agent on the same database
// continues the conversation.
func TestSessionSQLAgentkitEndToEnd(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	mk := func() log.Store {
		st, err := log.NewSQL(db, log.SQLite, "agents")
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
	// the log alone is the thread: same facts as agentkit reports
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
	// a new process (fresh store handle set, same DB) continues the thread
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
