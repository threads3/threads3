package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/log/logtest"
	"github.com/threads3/threads3/x/serve"
)

// pgSessionStore supplies a log.Store in a dedicated per-test schema
// when THREADS3_PG_DSN is set (scripts/pgtest.sh provides it).
func pgSessionStore(t *testing.T) log.Store {
	t.Helper()
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	t.Cleanup(func() { db.Close() })
	st, err := log.NewSQL(db, log.Postgres, "test")
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// freshSchema creates a dedicated schema dropped at cleanup.
func freshSchema(t *testing.T, ctx context.Context, dsn string) string {
	t.Helper()
	schema := "t3s_" + func() string {
		var b [6]byte
		if _, err := rand.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(b[:])
	}()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
		admin.Close(context.Background())
	})
	return schema
}

func TestSQLRangeReaderPostgres(t *testing.T) {
	st := pgSessionStore(t)
	ranged, ok := st.(log.RangeReader)
	if !ok {
		t.Fatal("SQL store does not implement RangeReader")
	}
	h, err := st.Create(t.Context(), log.Header{ID: "ranged"})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"one", "two"} {
		if _, err := h.Append(t.Context(), logtest.Msg("user", text)); err != nil {
			h.Close()
			t.Fatal(err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := ranged.ReadEntries(t.Context(), "ranged", 1, 1)
	if err != nil || len(entries) != 1 || entries[0].Seq != 1 {
		t.Fatalf("postgres ranged read: %+v, %v", entries, err)
	}
}

func TestDurableSQLContractPostgres(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store {
		return pgSessionStore(t)
	})
}

func TestSessionSQLContractPostgres(t *testing.T) {
	logtest.Run(t, func(t *testing.T) log.Store {
		return pgSessionStore(t)
	})
}

func TestSessionSQLAuditMigrationPostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	for _, ddl := range []string{
		`CREATE TABLE kernel_sessions (scope TEXT NOT NULL, id TEXT NOT NULL, version BIGINT NOT NULL, created_ns BIGINT NOT NULL, updated_ns BIGINT NOT NULL, parent TEXT NOT NULL DEFAULT '', forked_at TEXT NOT NULL DEFAULT '', meta TEXT NOT NULL, PRIMARY KEY (scope, id))`,
		`CREATE TABLE kernel_session_entries (scope TEXT NOT NULL, session_id TEXT NOT NULL, seq BIGINT NOT NULL, id TEXT NOT NULL, parent TEXT NOT NULL, type VARCHAR(64) NOT NULL, time_ns BIGINT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (scope, session_id, seq), UNIQUE (scope, session_id, id))`,
		`CREATE TABLE kernel_leases (scope TEXT NOT NULL, thread_id TEXT NOT NULL, owner TEXT NOT NULL, expires_ms BIGINT NOT NULL, PRIMARY KEY (scope, thread_id))`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := log.NewSQL(db, log.Postgres, "audit"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='kernel_session_entries' AND column_name='prev_hash'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("prev_hash columns %d", n)
	}
}

func TestSQLQueueSmokePostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	q, err := serve.NewSQLQueue(db, log.Postgres, "queue-smoke", serve.WithSQLQueueLeaseTTL(100*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run1", Agent: "tester", Thread: "thread1", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().Input.Messages[0].Content[0].Text != "hello" {
		t.Fatalf("input roundtrip %+v", lease.Task().Input)
	}
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	if err := q.CancelTask(ctx, "run1"); err != nil {
		t.Fatal(err)
	}
	// Exercise the ownership-checked release path on every SQL dialect. The
	// x/serve worker uses it when a distributed worker cannot construct the
	// leased agent yet; dialect-specific timestamp arithmetic must therefore be
	// covered by the database smoke tests rather than only by SQLite.
	if err := q.Enqueue(ctx, serve.Task{ID: "run-release", Agent: "tester", Thread: "thread1", Input: agent.Prompt("release")}); err != nil {
		t.Fatal(err)
	}
	releaseLease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	releasing, ok := releaseLease.(serve.ReleasingLease)
	if !ok {
		t.Fatalf("SQL lease does not implement ReleasingLease: %T", releaseLease)
	}
	if err := releasing.Release(ctx); err != nil {
		t.Fatal(err)
	}
	released, err := q.Run(ctx, "run-release")
	if err != nil {
		t.Fatal(err)
	}
	if released.Status != "queued" {
		t.Fatalf("released run %+v", released)
	}
}

// TestSQLQueueMigrationLockPostgres reproduces the admission race that makes
// migration drain checks unsafe. The queue table lock pauses publication after
// the admission transaction has read the active assignment but before its run
// row commits. Before the fix, the migration hold could commit in that gap;
// after the fix the admission holds the assignment row lock, so the migration
// cannot report success until the earlier admission is fully visible.
func TestSQLQueueMigrationLockPostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	q, err := serve.NewSQLQueue(db, log.Postgres, "queue-migration-lock", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if _, err := q.EnsureWorkerAssignment(ctx, "task-lock", "host-a"); err != nil {
		t.Fatal(err)
	}
	publicationLock, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publicationLock.ExecContext(ctx, "LOCK TABLE serve_queue IN ACCESS EXCLUSIVE MODE"); err != nil {
		publicationLock.Rollback()
		t.Fatal(err)
	}
	enqueueDone := make(chan error, 1)
	go func() {
		enqueueDone <- q.EnqueueWithWorkerAssignment(ctx, serve.Task{ID: "run-lock", Agent: "task-lock", Thread: "tenant/user/lock", Placement: "host-a", Input: agent.Prompt("lock")})
	}()
	// Give admission time to pass first-use insertion and assignment validation
	// and reach the intentionally locked queue publication statement.
	time.Sleep(150 * time.Millisecond)
	holdDone := make(chan error, 1)
	go func() {
		_, err := q.BeginWorkerAssignmentMigration(ctx, "task-lock", "host-a")
		holdDone <- err
	}()
	select {
	case err := <-holdDone:
		publicationLock.Rollback()
		t.Fatalf("migration hold committed while an earlier admission was still unpublished: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err := publicationLock.Rollback(); err != nil {
		t.Fatalf("release publication lock: %v", err)
	}
	if err := <-enqueueDone; err != nil {
		t.Fatalf("enqueue after publication unlock = %v", err)
	}
	if err := <-holdDone; err != nil {
		t.Fatalf("migration hold after serialized admission = %v", err)
	}
}

func TestSQLQueuePlacementPostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	hostA, err := serve.NewSQLQueue(db, log.Postgres, "queue-placement",
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements("host-雪"))
	if err != nil {
		t.Fatal(err)
	}
	defer hostA.Close()
	foreign := serve.Task{ID: "run-01-foreign", Agent: "tester", Thread: "foreign", Placement: "host-b", Input: agent.Prompt("foreign")}
	local := serve.Task{ID: "run-02-local", Agent: "tester", Thread: "local", Placement: "host-雪", Input: agent.Prompt("local")}
	universal := serve.Task{ID: "run-03-universal", Agent: "tester", Thread: "universal", Input: agent.Prompt("universal")}
	for _, task := range []serve.Task{foreign, local, universal} {
		if err := hostA.Enqueue(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{local.ID, universal.ID} {
		lease, err := hostA.Dequeue(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if lease.Task().ID != want {
			t.Fatalf("dequeued %+v, want %s", lease.Task(), want)
		}
		if err := lease.Done(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The foreign row must still be immediately available rather than having
	// been leased/released by the mismatched host-a worker.
	unfiltered, err := serve.NewSQLQueue(db, log.Postgres, "queue-placement", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer unfiltered.Close()
	lease, err := unfiltered.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != foreign.ID || got.Placement != "host-b" {
		t.Fatalf("foreign lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePlacementPostgresIgnoresNULInInput(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	q, err := serve.NewSQLQueue(db, log.Postgres, "queue-placement-nul",
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements("host-a"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	// JSON permits the escaped NUL in a prompt, but PostgreSQL jsonb extraction
	// cannot convert it to text. Placement filtering must not cast arbitrary
	// task input as JSONB merely to route an unrelated row.
	if err := q.Enqueue(ctx, serve.Task{ID: "nul-input", Agent: "tester", Thread: "thread", Input: agent.Prompt("contains \u0000 NUL")}); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	lease, err := q.Dequeue(wait)
	if err != nil {
		t.Fatalf("placement worker stalled on valid NUL input: %v", err)
	}
	if lease.Task().ID != "nul-input" {
		t.Fatalf("dequeued %+v", lease.Task())
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueWorkerDirectoryPostgres(t *testing.T) {
	dsn := os.Getenv("THREADS3_PG_DSN")
	if dsn == "" {
		t.Skip("THREADS3_PG_DSN not set")
	}
	ctx := context.Background()
	schema := freshSchema(t, ctx, dsn)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	db := sql.OpenDB(stdlib.GetConnector(*cfg))
	defer db.Close()
	q, err := serve.NewSQLQueue(db, log.Postgres, "worker-directory-雪")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.HeartbeatWorker(ctx, "worker-雪", serve.SQLWorkerHeartbeat{Placements: []string{"host-雪"}, Agents: []serve.SQLWorkerAgent{{Name: "task-b", Placement: "host-雪"}, {Name: "task-a"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.HeartbeatWorker(ctx, "worker-雪", serve.SQLWorkerHeartbeat{Placements: []string{"host-雪"}, Agents: []serve.SQLWorkerAgent{{Name: "task-c", Placement: "host-雪"}}}); err != nil {
		t.Fatal(err)
	}
	entries, err := q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].ID != "worker-雪" || len(entries[0].Agents) != 1 || entries[0].Agents[0].Name != "task-c" {
		t.Fatalf("worker directory round trip = %+v", entries)
	}
	if err := q.RemoveWorker(ctx, "worker-雪"); err != nil {
		t.Fatal(err)
	}
	entries, err = q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("removed worker still listed: %+v", entries)
	}

	assignment, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-雪")
	if err != nil || assignment.Revision != 1 || assignment.State != serve.SQLWorkerAssignmentActive {
		t.Fatalf("initial assignment = %+v, %v", assignment, err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("placement conflict error = %v", err)
	}
	migrated, err := q.MigrateWorkerAssignment(ctx, "task-雪", "host-雪", "host-b")
	if err != nil || migrated.Placement != "host-b" || migrated.Revision != 2 {
		t.Fatalf("migrated assignment = %+v, %v", migrated, err)
	}
	revoked, err := q.RevokeWorkerAssignment(ctx, "task-雪")
	if err != nil || revoked.State != serve.SQLWorkerAssignmentRevoked {
		t.Fatalf("revoked assignment = %+v, %v", revoked, err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("revoked rediscovery error = %v", err)
	}
	reinstated, err := q.ReinstateWorkerAssignment(ctx, "task-雪", "host-c")
	if err != nil || reinstated.State != serve.SQLWorkerAssignmentActive || reinstated.Placement != "host-c" {
		t.Fatalf("reinstated assignment = %+v, %v", reinstated, err)
	}

	if _, err := q.EnsureWorkerAssignment(ctx, "task-migration-pg", "host-a"); err != nil {
		t.Fatal(err)
	}
	held, err := q.BeginWorkerAssignmentMigration(ctx, "task-migration-pg", "host-a")
	if err != nil || held.State != serve.SQLWorkerAssignmentMigrating || held.Placement != "host-a" {
		t.Fatalf("migration hold = %+v, %v", held, err)
	}
	completed, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration-pg", "host-a", "host-b")
	if err != nil || completed.State != serve.SQLWorkerAssignmentActive || completed.Placement != "host-b" {
		t.Fatalf("completed migration = %+v, %v", completed, err)
	}
	atomicTask := serve.Task{ID: "run-atomic-pg", Agent: "task-atomic-pg", Thread: "tenant/user/atomic", Placement: "host-atomic", Input: agent.Prompt("atomic")}
	if err := q.EnqueueWithWorkerAssignment(ctx, atomicTask); err != nil {
		t.Fatal(err)
	}
	assignment, err = q.WorkerAssignment(ctx, "task-atomic-pg")
	if err != nil || assignment.State != serve.SQLWorkerAssignmentActive || assignment.Placement != "host-atomic" {
		t.Fatalf("atomic admission assignment = %+v, %v", assignment, err)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-atomic-pg"); err != nil {
		t.Fatal(err)
	}
	atomicTask.ID = "run-atomic-retired-pg"
	if err := q.EnqueueWithWorkerAssignment(ctx, atomicTask); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("retired atomic admission error = %v", err)
	}
}
