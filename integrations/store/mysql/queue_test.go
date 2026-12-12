package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/x/serve"
)

// TestSQLQueueScopeComparisonExact reproduces MySQL's default case-insensitive
// database collation against the serve queue tables. Scope is an isolation
// boundary, not a display label: Scope and scope must never share rows merely
// because the database was created with an ai_ci collation.
func TestSQLQueueScopeComparisonExact(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	upper, err := serve.NewSQLQueue(db, log.MySQL, "Scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer upper.Close()
	lower, err := serve.NewSQLQueue(db, log.MySQL, "scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer lower.Close()
	if err := upper.Enqueue(ctx, serve.Task{ID: "run-scope", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	runs, err := lower.Runs(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("lowercase scope listed uppercase rows: %+v", runs)
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	lease, err := lower.Dequeue(short)
	if err == nil {
		_ = lease.Done(context.Background())
		t.Fatal("lowercase scope dequeued uppercase-scope work")
	}
	lease, err = upper.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().ID != "run-scope" {
		t.Fatalf("uppercase scope dequeued %+v", lease.Task())
	}
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueueImmediateRenewalSameMillisecond reproduces the startup ordering
// introduced by synchronous lease validation: a worker dequeues a row and
// immediately renews it, often inside the same database millisecond. With the
// default MySQL changed-row protocol both UPDATE statements compute the same
// lease expiry, so the second update can legitimately affect zero rows even
// though ownership is still ours. Renewal must distinguish that unchanged row
// from a genuinely missing or stolen lease.
func TestSQLQueueImmediateRenewalSameMillisecond(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Keep every queue statement on one MySQL session and pin that session's
	// NOW()/CURRENT_TIMESTAMP clock. This makes the unchanged-expiry case
	// deterministic rather than dependent on sub-millisecond scheduling.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`SET TIMESTAMP = 2000000000.123`); err != nil {
		t.Fatalf("pin MySQL timestamp: %v", err)
	}
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "immediate-renew", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run-renew-fixed-clock", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Renew(ctx); err != nil {
		t.Fatalf("renewal lost a lease it still owned: %v", err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueueLegacyMySQLNonASCIIScope reproduces a pre-existing queue table
// created with a non-UTF8 latin1 collation. The scope café is representable
// there, so admission succeeds; a byte-wise comparison against the UTF-8
// connection spelling must not strand that row from its own worker.
func TestSQLQueueLegacyMySQLNonASCIIScope(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	legacy := []string{
		`CREATE TABLE serve_queue (
    scope VARCHAR(191) NOT NULL,
    id VARCHAR(191) NOT NULL,
    agent VARCHAR(191) NOT NULL,
    thread_id VARCHAR(191) NOT NULL,
    input LONGTEXT NOT NULL,
    enqueued_ms BIGINT NOT NULL,
    owner VARCHAR(191) NOT NULL DEFAULT '',
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    attempts BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (scope, id),
    KEY serve_queue_ready (scope, lease_until_ms, enqueued_ms, id)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci`,
		`CREATE TABLE serve_runs (
    scope VARCHAR(191) NOT NULL,
    id VARCHAR(191) NOT NULL,
    agent VARCHAR(191) NOT NULL,
    thread_id VARCHAR(191) NOT NULL,
    run_status VARCHAR(191) NOT NULL,
    run_result LONGTEXT,
    run_error LONGTEXT,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, id)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci`,
	}
	for _, ddl := range legacy {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "café", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run-cafe", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	lease, err := q.Dequeue(short)
	if err != nil {
		t.Fatalf("non-ASCII scope could not dequeue its own row: %v", err)
	}
	if lease.Task().ID != "run-cafe" {
		t.Fatalf("dequeued %+v", lease.Task())
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueueMySQLColumnCollationOverride reproduces a manually provisioned
// table whose default is binary but whose scope column was explicitly left at
// the case-insensitive database collation. Table-level catalog checks must not
// be treated as proof that the identifier columns themselves compare exactly.
func TestSQLQueueMySQLColumnCollationOverride(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, ddl := range serve.SQLQueueDDL(log.MySQL) {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"serve_queue", "serve_runs"} {
		if _, err := db.Exec(`ALTER TABLE ` + table + ` MODIFY scope VARCHAR(191) COLLATE utf8mb4_0900_ai_ci NOT NULL`); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	upper, err := serve.NewSQLQueue(db, log.MySQL, "Scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer upper.Close()
	lower, err := serve.NewSQLQueue(db, log.MySQL, "scope", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer lower.Close()
	if err := upper.Enqueue(ctx, serve.Task{ID: "run-override", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	runs, err := lower.Runs(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("case-equivalent scope listed foreign rows: %+v", runs)
	}
}

// TestSQLQueueLegacyMySQLDoesNotRequireAlter reproduces a least-privilege
// worker upgrading a database whose queue tables already exist. Queue startup
// must not depend on acquiring a new ALTER grant just to resume existing jobs.
func TestSQLQueueLegacyMySQLDoesNotRequireAlter(t *testing.T) {
	_, dsn := mysqlStore(t)
	root, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, ddl := range serve.SQLQueueDDL(log.MySQL) {
		if _, err := root.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"serve_queue", "serve_runs"} {
		if _, err := root.Exec(`ALTER TABLE ` + table + ` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := gomysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Exec(`DROP USER IF EXISTS 'queue_noalter'@'%'`); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Exec(`CREATE USER 'queue_noalter'@'%' IDENTIFIED BY 'queue-noalter-pw'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = root.Exec(`DROP USER IF EXISTS 'queue_noalter'@'%'`) })
	if _, err := root.Exec(`GRANT CREATE, SELECT, INSERT, UPDATE, DELETE ON ` + cfg.DBName + `.* TO 'queue_noalter'@'%'`); err != nil {
		t.Fatal(err)
	}
	cfg.User = "queue_noalter"
	cfg.Passwd = "queue-noalter-pw"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "limited", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run-limited", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().ID != "run-limited" {
		t.Fatalf("dequeued %+v", lease.Task())
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueueMySQLLatin1InterpolatedConnection reproduces a client connection
// that both forces a legacy charset and interpolates parameters locally. The
// exact comparison must remain valid SQL for the literal produced by that
// connection rather than only for server-side utf8mb4 parameters.
func TestSQLQueueMySQLLatin1InterpolatedConnection(t *testing.T) {
	_, dsn := mysqlStore(t)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("mysql", dsn+sep+"charset=latin1&interpolateParams=true")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "interpolated", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "run-interpolated", Agent: "tester", Thread: "thread", Input: agent.Prompt("hello")}); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().ID != "run-interpolated" {
		t.Fatalf("dequeued %+v", lease.Task())
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestSQLQueuePlacementMySQL exercises the JSON-document placement predicate
// on a legacy-compatible queue table. Mismatched rows must remain visible to
// their owning placement without first being leased by another worker.
func TestSQLQueuePlacementMySQL(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	hostA, err := serve.NewSQLQueue(db, log.MySQL, "placement-mysql",
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements("host-雪"))
	if err != nil {
		t.Fatal(err)
	}
	defer hostA.Close()
	foreign := serve.Task{ID: "run-01-foreign", Agent: "tester", Thread: "foreign", Placement: "HOST-雪", Input: agent.Prompt("foreign")}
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
	unfiltered, err := serve.NewSQLQueue(db, log.MySQL, "placement-mysql", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer unfiltered.Close()
	lease, err := unfiltered.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != foreign.ID || got.Placement != "HOST-雪" {
		t.Fatalf("foreign lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueRejectsOversizedScopeMySQL(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// INSERT IGNORE must never be allowed to turn an overlong scope into a
	// different truncated routing namespace; MySQL otherwise converts that data
	// error into a warning and silently writes the shorter key.
	if _, err := serve.NewSQLQueue(db, log.MySQL, strings.Repeat("s", 192)); err == nil {
		t.Fatal("oversized MySQL queue scope accepted")
	}
}

// TestSQLQueueConcurrentAssignedAdmissionMySQL exercises the exact row-locking
// shape used by remote admission. MySQL's INSERT IGNORE uses a shared duplicate-
// check lock on an existing row; when followed by an exclusive lock request,
// overlapping admissions can be chosen as deadlock victims. Admission therefore
// uses a semantic no-op upsert that takes the exclusive row lock in one step.
// This test cannot control the scheduler inside database/sql, but repeated
// same-row overlaps make a regression to the shared-lock shape visible in real
// MySQL integration runs while asserting the important external invariant:
// overlapping valid admissions serialize and both publish their distinct runs.
func TestSQLQueueConcurrentAssignedAdmissionMySQL(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "queue-admission-lock")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if _, err := q.EnsureWorkerAssignment(ctx, "task-lock", "host-a"); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 12; round++ {
		start := make(chan struct{})
		errs := make(chan error, 2)
		for _, suffix := range []string{"a", "b"} {
			go func(suffix string) {
				<-start
				errs <- q.EnqueueWithWorkerAssignment(ctx, serve.Task{ID: fmt.Sprintf("run-lock-%s-%d", suffix, round), Agent: "task-lock", Thread: "tenant/user/lock", Placement: "host-a", Input: agent.Prompt("lock")})
			}(suffix)
		}
		close(start)
		for i := 0; i < 2; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("concurrent assigned admission round %d: %v", round, err)
			}
		}
	}
}

func TestSQLQueueWorkerDirectoryMySQL(t *testing.T) {
	_, dsn := mysqlStore(t)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	q, err := serve.NewSQLQueue(db, log.MySQL, "worker-directory-雪")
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
	if len(entries) != 1 || entries[0].ID != "worker-雪" || len(entries[0].Agents) != 1 || entries[0].Agents[0].Name != "task-c" || entries[0].Agents[0].Placement != "host-雪" {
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

	assignment, err := q.EnsureWorkerAssignment(ctx, "Task-雪", "host-雪")
	if err != nil || assignment.Revision != 1 || assignment.State != serve.SQLWorkerAssignmentActive {
		t.Fatalf("initial assignment = %+v, %v", assignment, err)
	}
	// Agent names use the same exact binary equality semantics as placement keys:
	// a case-only difference is a distinct assignment, not a collation collision.
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-雪"); err != nil {
		t.Fatalf("case-distinct assignment rejected: %v", err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "Task-雪", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("placement conflict error = %v", err)
	}
	migrated, err := q.MigrateWorkerAssignment(ctx, "Task-雪", "host-雪", "host-b")
	if err != nil || migrated.Placement != "host-b" || migrated.Revision != 2 {
		t.Fatalf("migrated assignment = %+v, %v", migrated, err)
	}
	revoked, err := q.RevokeWorkerAssignment(ctx, "Task-雪")
	if err != nil || revoked.State != serve.SQLWorkerAssignmentRevoked {
		t.Fatalf("revoked assignment = %+v, %v", revoked, err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "Task-雪", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("revoked rediscovery error = %v", err)
	}
	reinstated, err := q.ReinstateWorkerAssignment(ctx, "Task-雪", "host-c")
	if err != nil || reinstated.State != serve.SQLWorkerAssignmentActive || reinstated.Placement != "host-c" {
		t.Fatalf("reinstated assignment = %+v, %v", reinstated, err)
	}

	if _, err := q.EnsureWorkerAssignment(ctx, "task-migration-mysql", "host-a"); err != nil {
		t.Fatal(err)
	}
	held, err := q.BeginWorkerAssignmentMigration(ctx, "task-migration-mysql", "host-a")
	if err != nil || held.State != serve.SQLWorkerAssignmentMigrating || held.Placement != "host-a" {
		t.Fatalf("migration hold = %+v, %v", held, err)
	}
	completed, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration-mysql", "host-a", "host-b")
	if err != nil || completed.State != serve.SQLWorkerAssignmentActive || completed.Placement != "host-b" {
		t.Fatalf("completed migration = %+v, %v", completed, err)
	}
	atomicTask := serve.Task{ID: "run-atomic-mysql", Agent: "task-atomic-mysql", Thread: "tenant/user/atomic", Placement: "host-atomic", Input: agent.Prompt("atomic")}
	if err := q.EnqueueWithWorkerAssignment(ctx, atomicTask); err != nil {
		t.Fatal(err)
	}
	assignment, err = q.WorkerAssignment(ctx, "task-atomic-mysql")
	if err != nil || assignment.State != serve.SQLWorkerAssignmentActive || assignment.Placement != "host-atomic" {
		t.Fatalf("atomic admission assignment = %+v, %v", assignment, err)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-atomic-mysql"); err != nil {
		t.Fatal(err)
	}
	atomicTask.ID = "run-atomic-retired-mysql"
	if err := q.EnqueueWithWorkerAssignment(ctx, atomicTask); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("retired atomic admission error = %v", err)
	}
}
