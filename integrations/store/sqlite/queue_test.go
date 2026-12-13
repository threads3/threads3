package sqlite_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/x/serve"
)

func openQueue(t *testing.T, scope string, ttl time.Duration) *serve.SQLQueue {
	t.Helper()
	q, err := serve.NewSQLQueue(openSessionDB(t), log.SQLite, scope,
		serve.WithSQLQueueLeaseTTL(ttl), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	return q
}

func queueTask(id, thread string) serve.Task {
	return serve.Task{ID: id, Agent: "tester", Thread: thread, Input: agent.Prompt("hello")}
}

func TestSQLQueueRejectsInvalidScope(t *testing.T) {
	for name, scope := range map[string]string{
		"oversized":    strings.Repeat("s", 192),
		"invalid utf8": string([]byte{0xff}),
		"NUL":          "scope\x00a",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := serve.NewSQLQueue(openSessionDB(t), log.SQLite, scope); err == nil {
				t.Fatal("invalid SQL queue scope accepted")
			}
		})
	}
}

func TestSQLQueueDequeueOrder(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-fifo", time.Second)
	for _, id := range []string{"run1", "run2"} {
		if err := q.Enqueue(ctx, queueTask(id, "thread1")); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"run1", "run2"} {
		lease, err := q.Dequeue(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if lease.Task().ID != want {
			t.Fatalf("dequeued %q, want %q", lease.Task().ID, want)
		}
		if err := lease.Done(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSQLQueuePlacementFiltersDequeue(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-placement-filter"
	newWorker := func(placements ...string) *serve.SQLQueue {
		q, err := serve.NewSQLQueue(db, log.SQLite, scope,
			serve.WithSQLQueueLeaseTTL(time.Second),
			serve.WithSQLQueuePollInterval(5*time.Millisecond),
			serve.WithSQLQueuePlacements(placements...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { q.Close() })
		return q
	}
	hostA := newWorker("unused-host", "host-雪")
	hostB := newWorker("host-b")
	foreign := queueTask("run-01-foreign", "thread-foreign")
	foreign.Placement = "host-b"
	local := queueTask("run-02-local", "thread-local")
	local.Placement = "host-雪"
	universal := queueTask("run-03-universal", "thread-universal")
	for _, task := range []serve.Task{foreign, local, universal} {
		if err := hostA.Enqueue(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	// host-a must skip the older host-b row rather than leasing and releasing
	// it ahead of every poll. Placement filtering preserves FIFO order among the
	// rows this worker is actually eligible to execute.
	lease, err := hostA.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != local.ID || got.Placement != "host-雪" {
		t.Fatalf("host-a first lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	lease, err = hostA.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != universal.ID || got.Placement != "" {
		t.Fatalf("host-a universal lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	lease, err = hostB.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != foreign.ID || got.Placement != "host-b" {
		t.Fatalf("host-b lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueExplicitEmptyPlacementOnlyClaimsUnconstrained(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-placement-empty-filter"
	q, err := serve.NewSQLQueue(db, log.SQLite, scope,
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	foreign := queueTask("run-01-placed", "thread-placed")
	foreign.Placement = "host-b"
	universal := queueTask("run-02-universal", "thread-universal")
	for _, task := range []serve.Task{foreign, universal} {
		if err := q.Enqueue(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != universal.ID || got.Placement != "" {
		t.Fatalf("empty-placement worker lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePlacementFilterCanExpandDynamically(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-placement-dynamic-filter"
	writer, err := serve.NewSQLQueue(db, log.SQLite, scope, serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	foreign := queueTask("run-dynamic-host-b", "thread-dynamic")
	foreign.Placement = "host-b"
	if err := writer.Enqueue(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	worker, err := serve.NewSQLQueue(db, log.SQLite, scope,
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements("host-a"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { worker.Close() })

	// The initial snapshot must not see host-b work. This mirrors a worker that
	// started before a scan registered the workspace owning that placement.
	wait, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	if _, err := worker.Dequeue(wait); !errors.Is(err, context.DeadlineExceeded) {
		cancel()
		t.Fatalf("initial dynamic dequeue error %v", err)
	}
	cancel()

	// Dynamic registration widens the atomically installed snapshot. The next
	// dequeue attempt sees the newly constructible workspace without recreating
	// the queue or dropping the durable row through a lease/release loop.
	if err := worker.SetPlacementFilter("host-a", "host-b"); err != nil {
		t.Fatal(err)
	}
	lease, err := worker.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != foreign.ID || got.Placement != "host-b" {
		t.Fatalf("expanded dynamic lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}

	// A failed replacement must not partially install a widened or corrupted
	// predicate. The old valid filter remains authoritative for later rows.
	if err := worker.SetPlacementFilter(string([]byte{'h', 0xff, 's', 't'})); err == nil {
		t.Fatal("invalid dynamic worker placement accepted")
	}
	next := queueTask("run-dynamic-host-b-next", "thread-dynamic-next")
	next.Placement = "host-b"
	if err := writer.Enqueue(ctx, next); err != nil {
		t.Fatal(err)
	}
	lease, err = worker.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != next.ID || got.Placement != "host-b" {
		t.Fatalf("dynamic lease after invalid replacement %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePlacementFilterSupportsLargeDynamicSet(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-placement-large-filter"
	writer, err := serve.NewSQLQueue(db, log.SQLite, scope, serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	local := queueTask("run-large-placement", "thread-large-placement")
	local.Placement = "host-999"
	if err := writer.Enqueue(ctx, local); err != nil {
		t.Fatal(err)
	}
	worker, err := serve.NewSQLQueue(db, log.SQLite, scope,
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { worker.Close() })
	placements := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		placements = append(placements, fmt.Sprintf("host-%03d", i))
	}
	oversized := append([]string(nil), placements...)
	for i := 1000; i <= 1024; i++ {
		oversized = append(oversized, fmt.Sprintf("host-%04d", i))
	}
	if err := worker.SetPlacementFilter(oversized...); err == nil {
		t.Fatal("oversized placement filter accepted")
	}
	if err := worker.SetPlacementFilter(placements...); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	lease, err := worker.Dequeue(wait)
	if err != nil {
		t.Fatalf("large placement filter dequeue: %v", err)
	}
	if got := lease.Task(); got.ID != local.ID || got.Placement != local.Placement {
		t.Fatalf("large placement lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePlacementDoesNotLeaseForeignRows(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-placement-negative"
	writer, err := serve.NewSQLQueue(db, log.SQLite, scope, serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	foreign := queueTask("foreign-only", "thread-foreign")
	foreign.Placement = "host-b"
	if err := writer.Enqueue(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	hostA, err := serve.NewSQLQueue(db, log.SQLite, scope,
		serve.WithSQLQueuePollInterval(5*time.Millisecond),
		serve.WithSQLQueuePlacements("host-雪"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hostA.Close() })
	wait, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := hostA.Dequeue(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("host-a foreign dequeue error %v", err)
	}
	// A mismatched worker must not even claim the row. If it did, this direct
	// unfiltered dequeue would observe owner/lease state instead of immediately
	// receiving the still-available task.
	lease, err := writer.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != foreign.ID || got.Placement != "host-b" {
		t.Fatalf("foreign row after negative dequeue %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueRejectsInvalidUTF8Placement(t *testing.T) {
	db := openSessionDB(t)
	invalid := string([]byte{'h', 0xff, 's', 't'})
	if _, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-invalid-utf8", serve.WithSQLQueuePlacements(invalid)); err == nil {
		t.Fatal("invalid UTF-8 worker placement accepted")
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-invalid-utf8")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	task := queueTask("invalid-utf8-placement", "thread")
	task.Placement = invalid
	if err := q.Enqueue(context.Background(), task); err == nil {
		t.Fatal("invalid UTF-8 task placement accepted")
	}

	task.ID = "run-nul-placement"
	task.Placement = "host\x00a"
	if err := q.Enqueue(context.Background(), task); err == nil {
		t.Fatal("NUL task placement accepted")
	}
	if _, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-invalid-utf8", serve.WithSQLQueuePlacements("host\x00a")); err == nil {
		t.Fatal("NUL worker placement accepted")
	}
}

func TestSQLQueuePlacementWorksWithLegacySchema(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	// Recreate the queue tables exactly as they existed before placement was
	// introduced. Placement lives in an additive side table precisely so this
	// legacy schema remains usable without an ALTER grant; existing rows simply
	// have no side-table metadata and are therefore unconstrained.
	for _, ddl := range []string{
		`CREATE TABLE serve_queue (
			scope TEXT NOT NULL,
			id TEXT NOT NULL,
			agent TEXT NOT NULL,
			thread_id TEXT NOT NULL,
			input TEXT NOT NULL,
			enqueued_ms BIGINT NOT NULL,
			owner TEXT NOT NULL DEFAULT '',
			lease_until_ms BIGINT NOT NULL DEFAULT 0,
			attempts BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (scope, id)
		)`,
		`CREATE INDEX serve_queue_ready ON serve_queue (scope, lease_until_ms, enqueued_ms, id)`,
		`CREATE TABLE serve_runs (
			scope TEXT NOT NULL,
			id TEXT NOT NULL,
			agent TEXT NOT NULL,
			thread_id TEXT NOT NULL,
			run_status TEXT NOT NULL,
			run_result TEXT,
			run_error TEXT,
			updated_ms BIGINT NOT NULL,
			PRIMARY KEY (scope, id)
		)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-migration", serve.WithSQLQueuePollInterval(5*time.Millisecond), serve.WithSQLQueuePlacements("host-a"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	var placementColumns int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('serve_queue') WHERE name='placement'`).Scan(&placementColumns); err != nil {
		t.Fatal(err)
	}
	if placementColumns != 0 {
		t.Fatalf("legacy schema unexpectedly gained placement column")
	}
	// A row written before the upgrade has no placement key in its JSON input.
	// It must remain universally visible instead of becoming a permanent head-of
	// line blocker for every placement-filtered replacement worker.
	if _, err := db.Exec(`INSERT INTO serve_queue (scope,id,agent,thread_id,input,enqueued_ms) VALUES (?,?,?,?,?,?)`,
		"queue-placement-migration", "legacy-unplaced", "tester", "legacy-thread", `{"messages":null}`, 1); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != "legacy-unplaced" || got.Placement != "" {
		t.Fatalf("legacy unplaced lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	task := queueTask("migration-placed", "thread")
	task.Placement = "host-a"
	if err := q.Enqueue(ctx, task); err != nil {
		t.Fatal(err)
	}
	lease, err = q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.ID != task.ID || got.Placement != "host-a" {
		t.Fatalf("migrated placement lease %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueRejectsOversizedPlacement(t *testing.T) {
	db := openSessionDB(t)
	if _, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-invalid", serve.WithSQLQueuePlacements(strings.Repeat("p", 192))); err == nil {
		t.Fatal("oversized worker placement accepted")
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-placement-invalid")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	task := queueTask("oversized-placement", "thread")
	task.Placement = strings.Repeat("p", 192)
	if err := q.Enqueue(context.Background(), task); err == nil {
		t.Fatal("oversized task placement accepted")
	}
}

func TestSQLQueueRunsForAgentScopesAcrossThreads(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-agent-runs", time.Second)
	first := queueTask("agent-run-1", "thread-one")
	second := queueTask("agent-run-2", "thread-two")
	other := queueTask("other-run-1", "thread-three")
	other.Agent = "other"
	for _, task := range []serve.Task{first, second, other} {
		if err := q.Enqueue(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	runs, err := q.RunsForAgent(ctx, "tester")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, run := range runs {
		seen[run.ID] = true
		if run.ID == other.ID {
			t.Fatalf("agent filter leaked other agent run: %+v", runs)
		}
	}
	if !seen[first.ID] || !seen[second.ID] || len(runs) != 2 {
		t.Fatalf("agent runs %+v, want %q and %q", runs, first.ID, second.ID)
	}
}

func TestSQLQueueRunsForAgentNeverTruncatesActiveRows(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	const scope = "queue-agent-active-retention"
	q, err := serve.NewSQLQueue(db, log.SQLite, scope)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	insert := `INSERT INTO serve_runs (scope,id,agent,thread_id,run_status,run_result,run_error,updated_ms) VALUES (?,?,?,?,?,?,?,?)`
	if _, err := tx.ExecContext(ctx, insert, scope, "active-run", "tester", "active-thread", "running", nil, nil, 1); err != nil {
		t.Fatal(err)
	}
	// Terminal operational rows are retained for context and bounded separately.
	// Even more than one listing page of them must not push the active row out:
	// a destructive workspace guard would otherwise miss exactly the work that
	// makes rollback unsafe.
	for i := 0; i < 1100; i++ {
		if _, err := tx.ExecContext(ctx, insert, scope, fmt.Sprintf("terminal-run-%04d", i), "tester", "terminal-thread", "done", nil, nil, i+2); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	runs, err := q.RunsForAgent(ctx, "tester")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1025 || runs[0].ID != "active-run" {
		t.Fatalf("active-first bounded runs len=%d first=%+v", len(runs), runs[0])
	}
}

func TestSQLQueuePreservesCallerIdentity(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-identity", time.Second)
	task := queueTask("run1", "thread1")
	task.Tenant = "tenant"
	task.User = "user"
	if err := q.Enqueue(ctx, task); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Task(); got.Tenant != "tenant" || got.User != "user" {
		t.Fatalf("dequeued identity %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePreservesResumeAnswers(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-resume", time.Second)
	withAnswers := queueTask("resume-answers", "thread1")
	withAnswers.ResumeAnswers = map[string]any{
		"agent/approval/one": true,
		"agent/input/2":      []any{map[string]any{"role": "user"}},
		"deep/approval/edit": map[string]any{"type": "edit", "args": map[string]any{"n": int64(9007199254740993)}},
	}
	continuation := queueTask("resume-continuation", "thread1")
	continuation.ResumeAnswers = map[string]any{}
	for _, task := range []serve.Task{withAnswers, continuation} {
		if err := q.Enqueue(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := lease.Task()
	if got.ResumeAnswers["agent/approval/one"] != true {
		t.Fatalf("boolean answer did not round trip: %#v", got.ResumeAnswers)
	}
	rawAnswers, err := json.Marshal(got.ResumeAnswers)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawAnswers), "9007199254740993") || strings.Contains(string(rawAnswers), "9007199254740992") {
		t.Fatalf("large integer did not round trip exactly: %s", rawAnswers)
	}
	if len(got.Input.Messages) != 1 {
		t.Fatalf("input unexpectedly mutated: %#v", got.Input)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	lease, err = q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Task().ResumeAnswers == nil || len(lease.Task().ResumeAnswers) != 0 {
		t.Fatalf("empty continuation answers did not remain non-nil: %#v", lease.Task().ResumeAnswers)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueuePreservesReconcileInput(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-reconcile",
		serve.WithSQLQueueLeaseTTL(time.Second), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	raw := json.RawMessage(`{"content":[{"type":"text","text":"charged"}],"big":9007199254740993}`)
	task := serve.Task{
		ID:     "reconcile-run",
		Agent:  "tester",
		Thread: "thread1",
		Reconcile: &serve.ReconcileInput{
			Key: "workflow/charge#1",
			Verdict: serve.ReconcileVerdict{
				Applied: true,
				Result:  raw,
				Note:    "operator verified",
				WriteID: "client-retry-1",
			},
		},
	}
	if err := q.Enqueue(ctx, task); err != nil {
		t.Fatal(err)
	}
	var stored string
	if err := db.QueryRow(`SELECT input FROM serve_queue WHERE scope='queue-reconcile' AND id='reconcile-run'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	// This struct models workers released before queued reconciliation: they
	// decode messages as an array and have no reconcile field at all. The row
	// must be undecodable to them before invocation. Otherwise their JSON
	// decoder would ignore the verdict and execute the row as an empty input.
	var legacy struct {
		Messages []schema.Message `json:"messages"`
	}
	if err := json.Unmarshal([]byte(stored), &legacy); err == nil {
		t.Fatalf("pre-reconcile worker decoded queued verdict %s as executable input", stored)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := lease.Task()
	if got.Reconcile == nil {
		t.Fatalf("reconcile input did not round trip: %+v", got)
	}
	if got.Reconcile.Key != "workflow/charge#1" || !got.Reconcile.Verdict.Applied || got.Reconcile.Verdict.Note != "operator verified" || got.Reconcile.Verdict.WriteID != "client-retry-1" {
		t.Fatalf("dequeued reconcile input %+v", got.Reconcile)
	}
	if string(got.Reconcile.Verdict.Result) != string(raw) {
		t.Fatalf("raw verdict result changed: %s", got.Reconcile.Verdict.Result)
	}
	if got.ResumeAnswers != nil || len(got.Input.Messages) != 0 || got.Input.Key != "" {
		t.Fatalf("reconcile task gained another execution shape: %+v", got)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueReadsLegacyRowsWithoutResumeAnswers(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-legacy", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	legacyInput, err := json.Marshal(struct {
		Key      string           `json:"key,omitempty"`
		Messages []schema.Message `json:"messages"`
	}{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "legacy"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO serve_queue (scope,id,agent,thread_id,input,enqueued_ms) VALUES ('queue-legacy','legacy-run','tester','thread1',?,1)`, string(legacyInput)); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	task := lease.Task()
	if task.ResumeAnswers != nil {
		t.Fatalf("legacy input row became a resume: %#v", task.ResumeAnswers)
	}
	if len(task.Input.Messages) != 1 || task.Input.Messages[0].Content[0].Text != "legacy" {
		t.Fatalf("legacy input did not round trip: %#v", task.Input)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLQueueSharedRunStates(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-runs", time.Second)
	if err := q.Enqueue(ctx, queueTask("run1", "thread1")); err != nil {
		t.Fatal(err)
	}
	run, err := q.Run(ctx, "run1")
	if err != nil || run.Status != "queued" || run.Agent != "tester" || run.Thread != "thread1" {
		t.Fatalf("queued state %+v err=%v", run, err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	run, err = q.Run(ctx, "run1")
	if err != nil || run.Status != "running" {
		t.Fatalf("running state %+v err=%v", run, err)
	}
	final := &serve.Run{ID: "run1", Agent: "tester", Thread: "thread1", Status: "done", Result: &agent.Result{Thread: "thread1", Status: agent.StatusReady}}
	if err := lease.(interface {
		DoneRun(context.Context, *serve.Run) error
	}).DoneRun(ctx, final); err != nil {
		t.Fatal(err)
	}
	run, err = q.Run(ctx, "run1")
	if err != nil || run.Status != "done" || run.Result == nil || run.Result.Status != agent.StatusReady {
		t.Fatalf("done state %+v err=%v", run, err)
	}
}

func TestSQLLeaseDoneRecordsTerminalRun(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-done-run", time.Second)
	if err := q.Enqueue(ctx, queueTask("run1", "thread1")); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
	run, err := q.Run(ctx, "run1")
	if err != nil || run.Status != "done" {
		t.Fatalf("done state %+v err=%v", run, err)
	}
}

func TestSQLQueueLeaseExpiryAndDone(t *testing.T) {
	ctx := context.Background()
	// Keep the nominal lease long enough that scheduler pauses cannot expire
	// it during the invisibility check, then expire it directly in SQL. The
	// test exercises queue visibility semantics without depending on wall-clock
	// timing margins or waiting for the nominal lease.
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "queue-test",
		serve.WithSQLQueueLeaseTTL(2*time.Second), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	if err := q.Enqueue(ctx, queueTask("run1", "thread1")); err != nil {
		t.Fatal(err)
	}
	first, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := first.Task(); got.ID != "run1" || got.Input.Messages[0].Content[0].Text != "hello" {
		t.Fatalf("first task %+v", got)
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	_, err = q.Dequeue(short)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("leased task visible early: %v", err)
	}
	if _, err := db.Exec(`UPDATE serve_queue SET lease_until_ms=0 WHERE scope='queue-test' AND id='run1'`); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var second serve.Lease
	for {
		second, err = q.Dequeue(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expired lease did not reappear: %v", err)
		}
	}
	if second.Task().ID != "run1" {
		t.Fatalf("recovered task %+v", second.Task())
	}
	if err := first.Done(ctx); !errors.Is(err, serve.ErrQueueLeaseLost) {
		t.Fatalf("stale done: %v, want ErrQueueLeaseLost", err)
	}
	if err := second.Done(ctx); err != nil {
		t.Fatal(err)
	}
	short, cancel = context.WithTimeout(ctx, 30*time.Millisecond)
	_, err = q.Dequeue(short)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("done task reappeared: %v", err)
	}
}

func TestSQLQueueCancelTask(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-cancel", time.Second)
	if err := q.Enqueue(ctx, queueTask("run1", "thread1")); err != nil {
		t.Fatal(err)
	}
	if err := q.CancelTask(ctx, "run1"); err != nil {
		t.Fatal(err)
	}
	if err := q.CancelTask(ctx, "run1"); err != nil {
		t.Fatalf("cancel is not idempotent: %v", err)
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	_, err := q.Dequeue(short)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled task dequeued: %v", err)
	}
}

func TestSQLQueueRenewKeepsLease(t *testing.T) {
	ctx := context.Background()
	q := openQueue(t, "queue-renew", time.Second)
	if err := q.Enqueue(ctx, queueTask("run1", "thread1")); err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = q.Dequeue(short)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("renewed lease visible early: %v", err)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestServeRunnerOnSQLQueue(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-test")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-test", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: st})
	if err != nil {
		t.Fatal(err)
	}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := st.Create(ctx, log.Header{ID: "sql-run", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	runID, err := s.EnqueueRun(ctx, "tester", "sql-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result.Text() != "hello" {
		t.Fatalf("run %+v", run)
	}
}

func TestServeControlPlaneCanDisableEmbeddedWorkers(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-control-plane")
	if err != nil {
		t.Fatal(err)
	}
	newQueue := func() *serve.SQLQueue {
		q, err := serve.NewSQLQueue(db, log.SQLite, "serve-control-plane", serve.WithSQLQueuePollInterval(5*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: st})
	if err != nil {
		t.Fatal(err)
	}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	controlQ := newQueue()
	control, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: controlQ, DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	h, err := st.Create(ctx, log.Header{ID: "control-plane-run", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	runID, err := control.EnqueueRun(ctx, "tester", "control-plane-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	// The split control plane must be able to admit durable work without
	// racing the execution plane for it. The queue poller is much faster than
	// this pause, so an accidental hidden embedded worker would consume the row
	// before the separate worker server below is even constructed.
	time.Sleep(50 * time.Millisecond)
	queued, err := control.Run(ctx, "control-plane-run", runID)
	if err != nil {
		t.Fatal(err)
	}
	if queued.Status != "queued" {
		t.Fatalf("control-plane consumed its own run: %+v", queued)
	}

	workerQ := newQueue()
	worker, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: workerQ, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Waiting on the control-plane server is deliberate: distributed run state
	// comes from the shared SQL row, so the client does not need to know which
	// worker process terminalized the execution.
	run, err := control.WaitRun(wait, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result.Text() != "hello" {
		t.Fatalf("distributed run %+v", run)
	}
}

func TestServeRunsSurviveSQLRestart(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-list-restart")
	if err != nil {
		t.Fatal(err)
	}
	newQueue := func() *serve.SQLQueue {
		q, err := serve.NewSQLQueue(db, log.SQLite, "serve-list-restart", serve.WithSQLQueuePollInterval(5*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	newServer := func(q *serve.SQLQueue) *serve.Server {
		a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: st})
		if err != nil {
			t.Fatal(err)
		}
		reg := serve.NewRegistry()
		reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
		s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q, Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, thread := range []string{"listed-sql-run", "other-sql-run"} {
		h, err := st.Create(ctx, log.Header{ID: thread, Meta: map[string]string{"agent": "tester"}})
		if err != nil {
			t.Fatal(err)
		}
		h.Close()
	}
	q1 := newQueue()
	s1 := newServer(q1)
	runID, err := s1.EnqueueRun(ctx, "tester", "listed-sql-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := s1.EnqueueRun(ctx, "tester", "other-sql-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	if _, err := s1.WaitRun(wait, runID); err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := s1.WaitRun(wait, otherID); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// The replacement server has an empty in-memory run table. Its only way to
	// expose the already admitted work is the shared SQL operational rows; this
	// is the restart case a console hits before it can offer cancellation.
	q2 := newQueue()
	s2 := newServer(q2)
	defer s2.Close()
	runs, err := s2.Runs(ctx, "listed-sql-run")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].ID != runID || runs[0].Status != "done" {
		t.Fatalf("restarted runs %+v, want done %q", runs, runID)
	}
	for _, run := range runs {
		if run.ID == otherID {
			t.Fatalf("thread filter leaked other run: %+v", runs)
		}
	}
}

type crashTestAgent struct {
	started chan struct{}
	once    sync.Once
}

func (a *crashTestAgent) Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error) {
	a.once.Do(func() { close(a.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func (a *crashTestAgent) Stream(context.Context, string, agent.Input) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *crashTestAgent) StreamFrom(context.Context, string, agent.Input, int64) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *crashTestAgent) Resume(context.Context, string, map[string]any) (*agent.Result, error) {
	return nil, context.Canceled
}
func (a *crashTestAgent) ResumeStream(context.Context, string, map[string]any) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *crashTestAgent) ResumeStreamFrom(context.Context, string, map[string]any, int64) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *crashTestAgent) Reconcile(context.Context, string, string, durable.Verdict) (*agent.Result, error) {
	return nil, context.Canceled
}
func (a *crashTestAgent) Steer(context.Context, string, ...schema.Message) error { return nil }

func TestServeShutdownLeavesSQLTaskForRecovery(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-shutdown")
	if err != nil {
		t.Fatal(err)
	}
	q1, err := serve.NewSQLQueue(db, log.SQLite, "serve-shutdown", serve.WithSQLQueueLeaseTTL(80*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	a := &crashTestAgent{started: make(chan struct{})}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q1, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	h, err := st.Create(ctx, log.Header{ID: "shutdown-run", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	runID, err := s.EnqueueRun(ctx, "tester", "shutdown-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-a.started:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not start")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Shutdown cancellation is only local worker teardown. Because execute does
	// not acknowledge the SQL lease, another worker can still recover this run;
	// WaitRun must not present that recoverable interruption as the terminal
	// cancelled outcome. The closed server reports its own shutdown boundary
	// instead, leaving final state to the worker that eventually owns the row.
	if _, err := s.WaitRun(ctx, runID); !errors.Is(err, serve.ErrQueueClosed) {
		t.Fatalf("recoverable shutdown wait err=%v", err)
	}

	q2, err := serve.NewSQLQueue(db, log.SQLite, "serve-shutdown", serve.WithSQLQueueLeaseTTL(80*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer q2.Close()
	wait, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	lease, err := q2.Dequeue(wait)
	if err != nil {
		t.Fatalf("shutdown task was not recoverable: %v", err)
	}
	if lease.Task().ID != runID {
		t.Fatalf("recovered %+v, want %q", lease.Task(), runID)
	}
	if err := lease.Done(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSQLCancellationStopsLeasedWorker(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-sql-cancel")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-sql-cancel", serve.WithSQLQueueLeaseTTL(90*time.Millisecond), serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	a := &crashTestAgent{started: make(chan struct{})}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := st.Create(ctx, log.Header{ID: "sql-cancel-run", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	runID, err := s.EnqueueRun(ctx, "tester", "sql-cancel-run", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-a.started:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not start")
	}
	if err := q.CancelTask(ctx, runID); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "cancelled" {
		t.Fatalf("run %+v", run)
	}
	req := httptest.NewRequest("GET", "/v1/threads/sql-cancel-run", nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Status == "running" || body.Status == "queued" {
		t.Fatalf("thread still active after cancellation: %+v", body)
	}
}

func TestServeWaitRunUsesSharedSQLState(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-shared")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-shared", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: st})
	if err != nil {
		t.Fatal(err)
	}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := st.Create(ctx, log.Header{ID: "shared-run", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "remote-run", Agent: "tester", Thread: "shared-run", Input: agent.Prompt("hi")}); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, "remote-run")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result.Text() != "hello" {
		t.Fatalf("shared run %+v", run)
	}
}

// TestServeSQLWorkerReleasesUnknownAgent reproduces heterogeneous worker
// startup in a distributed queue: intake can admit a row before a separate
// worker process has scanned and registered that workspace agent. Treating the
// temporary registry miss as execution failure would acknowledge and delete
// the only durable copy, so the later scan could never recover the prompt.
func TestServeSQLWorkerReleasesUnknownAgent(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-unknown-agent")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-unknown-agent", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	h, err := st.Create(ctx, log.Header{ID: "unknown-agent-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	registry := serve.NewRegistry()
	s, err := serve.New(serve.Config{Agents: registry, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := q.Enqueue(ctx, serve.Task{ID: "unknown-agent-run", Agent: "tester", Thread: "unknown-agent-thread", Input: agent.Prompt("hi")}); err != nil {
		t.Fatal(err)
	}
	// Wait until the already running worker has actually leased the row while
	// the agent is absent, then imitate the worker filesystem scan catching up.
	// Attempts are incremented inside dequeue's SQL transaction, so this avoids
	// depending on whether 30ms happened to be enough scheduling time on CI.
	leaseDeadline := time.Now().Add(2 * time.Second)
	for {
		var attempts int
		err := db.QueryRow(`SELECT attempts FROM serve_queue WHERE scope='serve-unknown-agent' AND id='unknown-agent-run'`).Scan(&attempts)
		if err == nil && attempts > 0 {
			break
		}
		if time.Now().After(leaseDeadline) {
			t.Fatalf("worker did not lease unknown-agent row before registration (scan err %v)", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("recovered")), Store: st})
	if err != nil {
		t.Fatal(err)
	}
	registry.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, "unknown-agent-run")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result.Text() != "recovered" {
		t.Fatalf("unknown-agent recovery run %+v", run)
	}
}

type selectiveBlockingAgent struct {
	crashTestAgent
	occupiedThread string
	release        <-chan struct{}
}

func (a *selectiveBlockingAgent) Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error) {
	if thread == a.occupiedThread {
		a.once.Do(func() { close(a.started) })
		select {
		case <-a.release:
			return nil, context.Canceled
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &agent.Result{Thread: thread, Status: agent.StatusReady}, nil
}

// TestServeDoesNotResurrectRemoteTerminalPlaceholder reproduces the admitting service's
// stale-copy hazard: its worker is occupied, a second worker completes the SQL
// row, and the terminal SQL row is later pruned. Admission must not create a
// never-executed local queued placeholder for distributed work; after bounded
// SQL retention ends, the honest result is absence rather than resurrection as
// queued work.
func TestServeDoesNotResurrectRemoteTerminalPlaceholder(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-remote-placeholder")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-remote-placeholder", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	for _, thread := range []string{"occupied-thread", "remote-terminal-thread"} {
		h, err := st.Create(ctx, log.Header{ID: thread, Meta: map[string]string{"agent": "tester"}})
		if err != nil {
			t.Fatal(err)
		}
		h.Close()
	}
	releaseOccupied := make(chan struct{})
	occupied := &selectiveBlockingAgent{
		crashTestAgent: crashTestAgent{started: make(chan struct{})},
		occupiedThread: "occupied-thread",
		release:        releaseOccupied,
	}
	controlRegistry := serve.NewRegistry()
	controlRegistry.Register("tester", func(context.Context) (serve.Agent, error) { return occupied, nil })
	control, err := serve.New(serve.Config{Agents: controlRegistry, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	occupiedRun, err := control.EnqueueRun(ctx, "tester", "occupied-thread", agent.Prompt("hold the control worker"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-occupied.started:
	case <-time.After(5 * time.Second):
		t.Fatal("control worker did not start the occupying run")
	}

	remoteAgent := &selectiveBlockingAgent{crashTestAgent: crashTestAgent{started: make(chan struct{})}}
	remoteRegistry := serve.NewRegistry()
	remoteRegistry.Register("tester", func(context.Context) (serve.Agent, error) { return remoteAgent, nil })
	remote, err := serve.New(serve.Config{Agents: remoteRegistry, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	targetRun, err := control.EnqueueRun(ctx, "tester", "remote-terminal-thread", agent.Prompt("run remotely"))
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	run, err := remote.WaitRun(wait, targetRun)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" {
		t.Fatalf("remote run before pruning %+v", run)
	}
	// Listing is the console path that first observes the remote terminal row.
	// Adoption through that summary-only path must still preserve the full SQL
	// result while it is retained; otherwise the local terminal copy would hide
	// it from subsequent Run lookups even before retention pruning.
	listedBeforePrune, err := control.Runs(ctx, "remote-terminal-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(listedBeforePrune) != 1 || listedBeforePrune[0].Status != "done" {
		t.Fatalf("shared run list before SQL pruning %+v", listedBeforePrune)
	}
	beforePrune, err := control.Run(ctx, "remote-terminal-thread", targetRun)
	if err != nil {
		t.Fatal(err)
	}
	if beforePrune.Status != "done" || beforePrune.Result == nil {
		t.Fatalf("adopted run before SQL pruning %+v", beforePrune)
	}
	// Simulate the queue implementation's bounded terminal-row retention. Once
	// the shared operational row is legitimately gone, the admitting service
	// must not resurrect its own never-executed copy as queued work.
	if _, err := db.Exec(`DELETE FROM serve_runs WHERE scope='serve-remote-placeholder' AND id=?`, targetRun); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Run(ctx, "remote-terminal-thread", targetRun); err == nil || err.Error() != "serve: run not found" {
		t.Fatalf("run after SQL pruning err=%v", err)
	}
	listed, err := control.Runs(ctx, "remote-terminal-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Fatalf("run list after SQL pruning %+v", listed)
	}
	close(releaseOccupied)
	wait, cancel = context.WithTimeout(ctx, 5*time.Second)
	_, _ = control.WaitRun(wait, occupiedRun)
	cancel()
}

// TestServeWaitRunStopsWhenServerCloses reproduces a distributed-queue shutdown
// boundary: work that never starts locally has no local runState whose done
// channel Close can close. WaitRun must still stop when this server shuts down;
// the durable row itself remains queued for other workers or a later process.
func TestServeWaitRunStopsWhenServerCloses(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-close-wait")
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-close-wait", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	h, err := st.Create(ctx, log.Header{ID: "close-wait-thread", Meta: map[string]string{"agent": "missing"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	registry := serve.NewRegistry()
	s, err := serve.New(serve.Config{Agents: registry, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, serve.Task{ID: "close-wait-run", Agent: "missing", Thread: "close-wait-thread", Input: agent.Prompt("queued")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = s.WaitRun(wait, "close-wait-run")
	if !errors.Is(err, serve.ErrQueueClosed) {
		t.Fatalf("WaitRun after server close err=%v", err)
	}
}

var errSQLInjected = errors.New("sqlite test injected crash")

type sqlInjectStore struct {
	base log.Store
	left int
	mu   sync.Mutex
}

func (s *sqlInjectStore) Create(ctx context.Context, h log.Header) (log.Handle, error) {
	base, err := s.base.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &sqlInjectHandle{Handle: base, store: s}, nil
}

func (s *sqlInjectStore) Open(ctx context.Context, id string, access log.Access) (log.Handle, error) {
	base, err := s.base.Open(ctx, id, access)
	if err != nil {
		return nil, err
	}
	return &sqlInjectHandle{Handle: base, store: s}, nil
}

func (s *sqlInjectStore) Stat(ctx context.Context, id string) (log.Info, error) {
	return s.base.Stat(ctx, id)
}
func (s *sqlInjectStore) List(ctx context.Context) ([]log.Info, error) { return s.base.List(ctx) }
func (s *sqlInjectStore) Delete(ctx context.Context, id string) error  { return s.base.Delete(ctx, id) }

type sqlInjectHandle struct {
	log.Handle
	store *sqlInjectStore
	once  sync.Once
}

func (h *sqlInjectHandle) Append(ctx context.Context, es ...log.Entry) ([]log.Entry, error) {
	h.store.mu.Lock()
	if h.store.left == 0 {
		h.store.mu.Unlock()
		h.once.Do(func() { h.Handle.Close() })
		return nil, errSQLInjected
	}
	h.store.left--
	h.store.mu.Unlock()
	return h.Handle.Append(ctx, es...)
}

func (h *sqlInjectHandle) Close() error {
	var err error
	h.once.Do(func() { err = h.Handle.Close() })
	return err
}

func TestServeQueuedReconcileOnSQLQueue(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	st, err := log.NewSQL(db, log.SQLite, "serve-reconcile")
	if err != nil {
		t.Fatal(err)
	}
	injected := &sqlInjectStore{base: st, left: 7}
	var calls atomic.Int32
	charge := tool.Func(tool.Spec{Name: "charge", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("charged", false), nil
		})
	initial, err := agent.New(agent.Config{
		Name: "tester", Model: fake.Script(fake.CallID("c1", "charge", `{}`), fake.Reply("done")),
		Store: injected, Tools: []tool.Tool{charge}, SnapshotEvery: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := initial.Invoke(ctx, "sql-reconcile", agent.Prompt("charge")); !errors.Is(err, errSQLInjected) {
		t.Fatalf("initial invoke error = %v, want injected crash", err)
	}
	h, err := st.Open(ctx, "sql-reconcile", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(ctx, h)
	_ = h.Close()
	if err != nil {
		t.Fatal(err)
	}
	effectKey := ""
	effectStartID := ""
	for _, entry := range entries {
		if !log.Effect.Is(entry) {
			continue
		}
		data, err := log.Effect.Decode(entry)
		if err != nil {
			t.Fatal(err)
		}
		if data.Phase == log.EffectPhaseStarted {
			effectKey = data.Key
			effectStartID = entry.ID
		}
	}
	if effectKey == "" {
		t.Fatal("no started outcome-unknown effect")
	}
	recovered, err := agent.New(agent.Config{
		Name: "tester", Model: fake.Script(fake.Reply("done")),
		Store: st, Tools: []tool.Tool{charge}, SnapshotEvery: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	q, err := serve.NewSQLQueue(db, log.SQLite, "serve-reconcile", serve.WithSQLQueuePollInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return recovered, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: st, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	resultRaw, err := json.Marshal(tool.TextResult("charged", false))
	if err != nil {
		t.Fatal(err)
	}
	runID, err := s.EnqueueReconcile(ctx, "tester", "sql-reconcile", effectKey, serve.ReconcileVerdict{Applied: true, Result: resultRaw})
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("queued reconcile run %+v calls=%d", run, calls.Load())
	}
	h, err = st.Open(ctx, "sql-reconcile", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err = log.All(ctx, h)
	_ = h.Close()
	if err != nil {
		t.Fatal(err)
	}
	writeID := ""
	reconciledEffectID := ""
	for _, entry := range entries {
		if !log.Reconcile.Is(entry) {
			continue
		}
		data, err := log.Reconcile.Decode(entry)
		if err != nil {
			t.Fatal(err)
		}
		if data.Key == effectKey {
			writeID = data.WriteID
			reconciledEffectID = data.EffectID
		}
	}
	if writeID != runID {
		t.Fatalf("queued reconcile write id %q, want run id %q", writeID, runID)
	}
	if reconciledEffectID != effectStartID {
		t.Fatalf("queued reconcile effect id %q, want started effect %q", reconciledEffectID, effectStartID)
	}
}

func TestSQLQueueWorkerDirectoryLifecycle(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-directory")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	other, err := serve.NewSQLQueue(db, log.SQLite, "worker-directory-other")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	first := []serve.SQLWorkerAgent{
		{Name: "task-b", Placement: "host-雪", Metadata: json.RawMessage(`{"thread":"local/operator/task-b","issue":12}`)},
		{Name: "task-a"},
	}
	if err := q.HeartbeatWorker(ctx, "worker-雪", serve.SQLWorkerHeartbeat{Placements: []string{"host-雪"}, Agents: first}); err != nil {
		t.Fatal(err)
	}
	if err := other.HeartbeatWorker(ctx, "worker-雪", serve.SQLWorkerHeartbeat{Agents: []serve.SQLWorkerAgent{{Name: "other-scope"}}}); err != nil {
		t.Fatal(err)
	}
	entries, err := q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("initial workers = %+v", entries)
	}
	if entries[0].ID != "worker-雪" || len(entries[0].Agents) != 2 || len(entries[0].Placements) != 1 || entries[0].Placements[0] != "host-雪" {
		t.Fatalf("initial worker entry = %+v", entries[0])
	}
	if entries[0].Agents[0].Name != "task-a" || entries[0].Agents[1].Name != "task-b" {
		t.Fatalf("heartbeat did not canonicalize agents: %+v", entries[0].Agents)
	}
	if entries[0].Agents[1].Placement != "host-雪" || string(entries[0].Agents[1].Metadata) != `{"thread":"local/operator/task-b","issue":12}` {
		t.Fatalf("placement/metadata round trip = %+v", entries[0].Agents)
	}
	if age := time.Since(entries[0].HeartbeatAt); age < 0 || age > 5*time.Second {
		t.Fatalf("heartbeat age %s for %+v", age, entries[0].HeartbeatAt)
	}

	// Two process instances may intentionally serve the same placement domain.
	// Their IDs, rather than the shared placement key, must be the directory key.
	if err := q.HeartbeatWorker(ctx, "worker-b", serve.SQLWorkerHeartbeat{Placements: []string{"host-雪"}, Agents: []serve.SQLWorkerAgent{{Name: "task-b", Placement: "host-雪"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.HeartbeatWorker(ctx, "worker-雪", serve.SQLWorkerHeartbeat{Placements: []string{"host-雪"}, Agents: []serve.SQLWorkerAgent{{Name: "task-c", Placement: "host-雪"}}}); err != nil {
		t.Fatal(err)
	}
	entries, err = q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("same-placement workers overwrote each other: %+v", entries)
	}
	byID := map[string]serve.SQLWorkerDirectoryEntry{}
	for _, entry := range entries {
		byID[entry.ID] = entry
	}
	if got := byID["worker-雪"].Agents; len(got) != 1 || got[0].Name != "task-c" {
		t.Fatalf("upsert did not replace capabilities: %+v", got)
	}
	if err := q.RemoveWorker(ctx, "worker-雪"); err != nil {
		t.Fatal(err)
	}
	entries, err = q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].ID != "worker-b" {
		t.Fatalf("remove/list workers = %+v", entries)
	}
	otherEntries, err := other.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(otherEntries) != 1 || otherEntries[0].ID != "worker-雪" {
		t.Fatalf("remove crossed scope boundary: %+v", otherEntries)
	}
}

func TestSQLQueueWorkerDirectoryValidationAndRetention(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-directory-validation")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	for name, test := range map[string]struct {
		workerID string
		agents   []serve.SQLWorkerAgent
	}{
		"empty worker id":     {"", nil},
		"worker NUL":          {"worker\x00a", nil},
		"empty agent":         {"worker", []serve.SQLWorkerAgent{{Name: ""}}},
		"duplicate agent":     {"worker", []serve.SQLWorkerAgent{{Name: "task"}, {Name: "task"}}},
		"placement NUL":       {"worker", []serve.SQLWorkerAgent{{Name: "task", Placement: "host\x00a"}}},
		"invalid worker utf8": {string([]byte{0xff}), nil},
		"metadata array":      {"worker", []serve.SQLWorkerAgent{{Name: "task", Metadata: json.RawMessage(`[]`)}}},
		"metadata invalid":    {"worker", []serve.SQLWorkerAgent{{Name: "task", Metadata: json.RawMessage(`{`)}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := q.HeartbeatWorker(ctx, test.workerID, serve.SQLWorkerHeartbeat{Agents: test.agents}); err == nil {
				t.Fatal("invalid worker heartbeat accepted")
			}
		})
	}
	tooMany := make([]serve.SQLWorkerAgent, 1025)
	for i := range tooMany {
		tooMany[i].Name = fmt.Sprintf("task-%d", i)
	}
	if err := q.HeartbeatWorker(ctx, "worker", serve.SQLWorkerHeartbeat{Agents: tooMany}); err == nil {
		t.Fatal("1025-agent heartbeat accepted")
	}

	// A heartbeat is operational metadata, not workflow evidence. Rows whose
	// heartbeat is more than one retention interval old are pruned by the next
	// successful heartbeat in the same scope, while other scopes stay isolated.
	if _, err := db.ExecContext(ctx, `INSERT INTO serve_workers (scope,worker_id,capabilities,heartbeat_ms) VALUES (?,?,?,0)`, "worker-directory-validation", "stale", "{\"placements\":[],\"agents\":[]}"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO serve_workers (scope,worker_id,capabilities,heartbeat_ms) VALUES (?,?,?,0)`, "worker-directory-other-retention", "stale-other", "{\"placements\":[],\"agents\":[]}"); err != nil {
		t.Fatal(err)
	}
	if err := q.HeartbeatWorker(ctx, "live", serve.SQLWorkerHeartbeat{}); err != nil {
		t.Fatal(err)
	}
	entries, err := q.ListWorkers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].ID != "live" || len(entries[0].Agents) != 0 {
		t.Fatalf("stale row survived pruning or empty agents lost: %+v", entries)
	}
	var otherCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM serve_workers WHERE scope=? AND worker_id=?`, "worker-directory-other-retention", "stale-other").Scan(&otherCount); err != nil {
		t.Fatal(err)
	}
	if otherCount != 1 {
		t.Fatal("same-scope pruning removed another scope's stale row")
	}
}

func TestSQLQueueWorkerDirectoryRejectsCorruptPayload(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-directory-corrupt")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.HeartbeatWorker(ctx, "worker", serve.SQLWorkerHeartbeat{Agents: []serve.SQLWorkerAgent{{Name: "task"}}}); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{"not-json", "null", `{"name":"task"}`} {
		if _, err := db.ExecContext(ctx, `UPDATE serve_workers SET capabilities=? WHERE scope=? AND worker_id=?`, payload, "worker-directory-corrupt", "worker"); err != nil {
			t.Fatal(err)
		}
		if _, err := q.ListWorkers(ctx); err == nil || !strings.Contains(err.Error(), "decode worker directory heartbeat") {
			t.Fatalf("corrupt capabilities payload %q list error = %v", payload, err)
		}
	}
}

func TestRemoteRegisteredSQLWorkIsReleasedByNonConstructingWorker(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "remote-registration-release")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	reg := serve.NewRegistry()
	if err := reg.RegisterRemote(serve.AgentInfo{Name: "task-remote", Placement: "worker-domain-remote"}); err != nil {
		t.Fatal(err)
	}
	svc, err := serve.New(serve.Config{Agents: reg, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	runID, err := svc.EnqueueRun(ctx, "task-remote", "tenant/user/thread", agent.Prompt("remote input"))
	if err != nil {
		t.Fatal(err)
	}
	// Give the worker several dequeue/release cycles. The exact cycle count is
	// not the property under test; the important safety invariant is that a
	// remote-only admission entry never becomes a terminal local failure merely
	// because this control-plane process cannot construct the remote workspace.
	deadline := time.Now().Add(2 * time.Second)
	var runs []serve.RunSummary
	for {
		runs, err = svc.RunsForAgent(ctx, "task-remote")
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) == 1 && runs[0].ID == runID && runs[0].Status == "queued" && runs[0].Error == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("remote-only run after non-constructing worker cycles = %+v", runs)
		}
		// A dequeue/release cycle can legitimately expose the row as running
		// while the non-constructing worker is deciding to release it. Poll the
		// stable post-release state instead of assuming that 150 ms is enough
		// on a loaded CI runner; the safety invariant remains that it never
		// becomes a terminal local failure.
		time.Sleep(10 * time.Millisecond)
	}
	assignment, err := q.WorkerAssignment(ctx, "task-remote")
	if err != nil {
		t.Fatal(err)
	}
	if assignment.State != serve.SQLWorkerAssignmentActive || assignment.Placement != "worker-domain-remote" {
		t.Fatalf("first remote admission did not create matching assignment: %+v", assignment)
	}
	if _, err := q.MigrateWorkerAssignment(ctx, "task-remote", "worker-domain-remote", "worker-domain-new"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EnqueueRun(ctx, "task-remote", "tenant/user/thread", agent.Prompt("stale registry")); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("stale remote registry bypassed assignment conflict: %v", err)
	}
	if _, err := q.MigrateWorkerAssignment(ctx, "task-remote", "worker-domain-new", "worker-domain-remote"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-remote"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EnqueueRun(ctx, "task-remote", "tenant/user/thread", agent.Prompt("after cleanup")); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("stale remote registry bypassed assignment tombstone: %v", err)
	}
}

func TestRejectedRemoteThreadCreationDoesNotPinAssignment(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "remote-thread-create-assignment")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	reg := serve.NewRegistry()
	if err := reg.RegisterRemote(serve.AgentInfo{Name: "task-remote-create", Placement: "worker-domain-remote"}); err != nil {
		t.Fatal(err)
	}
	svc, err := serve.New(serve.Config{
		Agents:         reg,
		Queue:          q,
		DisableWorkers: true,
		ThreadMetadata: func(context.Context, string, string) (map[string]string, error) {
			return nil, errors.New("workspace binding rejected")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	req := httptest.NewRequest(http.MethodPost, "/v1/threads", strings.NewReader(`{"agent":"task-remote-create","id":"tenant/user/thread"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code == http.StatusCreated {
		t.Fatal("metadata rejection unexpectedly created thread")
	}
	if _, err := q.WorkerAssignment(ctx, "task-remote-create"); !errors.Is(err, serve.ErrWorkerAssignmentNotFound) {
		t.Fatalf("rejected thread creation pinned assignment: %v", err)
	}
}

func TestEnqueueWithWorkerAssignmentIsAtomic(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignment-atomic-enqueue")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	if err := q.Enqueue(ctx, serve.Task{ID: "run-duplicate", Agent: "existing", Thread: "tenant/user/existing", Input: agent.Prompt("existing")}); err != nil {
		t.Fatal(err)
	}
	duplicate := serve.Task{ID: "run-duplicate", Agent: "task-atomic", Thread: "tenant/user/atomic", Placement: "worker-domain", Input: agent.Prompt("atomic")}
	if err := q.EnqueueWithWorkerAssignment(ctx, duplicate); err == nil {
		t.Fatal("duplicate queue row accepted")
	}
	if _, err := q.WorkerAssignment(ctx, "task-atomic"); !errors.Is(err, serve.ErrWorkerAssignmentNotFound) {
		t.Fatalf("failed queue publication left first-use assignment: %v", err)
	}

	if _, err := q.RevokeWorkerAssignment(ctx, "task-retired"); err != nil {
		t.Fatal(err)
	}
	retired := serve.Task{ID: "run-retired", Agent: "task-retired", Thread: "tenant/user/retired", Placement: "worker-domain", Input: agent.Prompt("retired")}
	if err := q.EnqueueWithWorkerAssignment(ctx, retired); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("retired assignment enqueue error = %v", err)
	}
	var queued int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM serve_queue WHERE scope=? AND id=?`, "worker-assignment-atomic-enqueue", "run-retired").Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 0 {
		t.Fatal("retired assignment published queue row")
	}
}

func TestSQLQueueWorkerAssignmentLifecycle(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignments")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	other, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignments-other")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	assignment, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-a")
	if err != nil {
		t.Fatal(err)
	}
	if assignment.State != serve.SQLWorkerAssignmentActive || assignment.Placement != "host-a" || assignment.Revision != 1 {
		t.Fatalf("initial assignment = %+v", assignment)
	}
	again, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-a")
	if err != nil || again.Revision != assignment.Revision {
		t.Fatalf("same-placement ensure = %+v, %v", again, err)
	}
	conflicted, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-b")
	if !errors.Is(err, serve.ErrWorkerAssignmentConflict) || conflicted.Placement != "host-a" {
		t.Fatalf("placement conflict = %+v, %v", conflicted, err)
	}
	if _, err := q.MigrateWorkerAssignment(ctx, "task-雪", "host-wrong", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("wrong-source migration error = %v", err)
	}
	migrated, err := q.MigrateWorkerAssignment(ctx, "task-雪", "host-a", "host-b")
	if err != nil {
		t.Fatal(err)
	}
	if migrated.Placement != "host-b" || migrated.Revision != assignment.Revision+1 {
		t.Fatalf("migrated assignment = %+v", migrated)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-a"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("old placement rediscovery error = %v", err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-b"); err != nil {
		t.Fatalf("new placement rediscovery rejected: %v", err)
	}

	revoked, err := q.RevokeWorkerAssignment(ctx, "task-雪")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.State != serve.SQLWorkerAssignmentRevoked || revoked.Placement != "host-b" || revoked.Revision != migrated.Revision+1 {
		t.Fatalf("revoked assignment = %+v", revoked)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-雪"); err != nil {
		t.Fatalf("idempotent revoke rejected: %v", err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-雪", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("revoked rediscovery error = %v", err)
	}
	if _, err := q.MigrateWorkerAssignment(ctx, "task-雪", "host-b", "host-c"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("revoked migration error = %v", err)
	}
	reinstated, err := q.ReinstateWorkerAssignment(ctx, "task-雪", "host-c")
	if err != nil {
		t.Fatal(err)
	}
	if reinstated.State != serve.SQLWorkerAssignmentActive || reinstated.Placement != "host-c" || reinstated.Revision != revoked.Revision+1 {
		t.Fatalf("reinstated assignment = %+v (revoked %+v)", reinstated, revoked)
	}

	if _, err := q.EnsureWorkerAssignment(ctx, "task-b", "host-c"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-b"); err != nil {
		t.Fatal(err)
	}
	listed, err := q.ListWorkerAssignments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 || listed[0].Agent != "task-b" || listed[1].Agent != "task-雪" {
		t.Fatalf("assignments = %+v", listed)
	}
	byAgent := map[string]serve.SQLWorkerAssignment{}
	for _, entry := range listed {
		byAgent[entry.Agent] = entry
	}
	if byAgent["task-b"].State != serve.SQLWorkerAssignmentRevoked || byAgent["task-雪"].State != serve.SQLWorkerAssignmentActive {
		t.Fatalf("assignment states after per-agent revoke = %+v", byAgent)
	}
	preRevoked, err := q.RevokeWorkerAssignment(ctx, "cleanup-before-discovery")
	if err != nil {
		t.Fatal(err)
	}
	if preRevoked.State != serve.SQLWorkerAssignmentRevoked || preRevoked.Placement != "" {
		t.Fatalf("pre-discovery tombstone = %+v", preRevoked)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "cleanup-before-discovery", "host-a"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("pre-discovery tombstone resurrected: %v", err)
	}
	if _, err := other.WorkerAssignment(ctx, "task-雪"); !errors.Is(err, serve.ErrWorkerAssignmentNotFound) {
		t.Fatalf("assignment crossed scope boundary: %v", err)
	}
}

func TestSQLQueueWorkerAssignmentValidationAndCorruption(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignment-validation")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for name, test := range map[string]struct {
		agent     string
		placement string
	}{
		"empty agent":        {"", "host"},
		"empty placement":    {"task", ""},
		"agent NUL":          {"task\x00a", "host"},
		"placement NUL":      {"task", "host\x00a"},
		"invalid agent utf8": {string([]byte{0xff}), "host"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := q.EnsureWorkerAssignment(ctx, test.agent, test.placement); err == nil {
				t.Fatal("invalid assignment accepted")
			}
		})
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task", "host"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task", "other"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("conflicting assignment error = %v", err)
	} else if strings.Contains(err.Error(), "host") {
		t.Fatalf("assignment conflict leaked stored worker topology: %q", err.Error())
	}
	if _, err := db.ExecContext(ctx, `UPDATE serve_worker_assignments SET assignment_state=? WHERE scope=? AND agent=?`, "missing", "worker-assignment-validation", "task"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.WorkerAssignment(ctx, "task"); err == nil || !strings.Contains(err.Error(), "invalid") {
		t.Fatalf("corrupt assignment state accepted: %v", err)
	}
}

func TestSQLQueueWorkerAssignmentMigrationHold(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignment-migration-hold")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	assignment, err := q.EnsureWorkerAssignment(ctx, "task-migration", "host-a")
	if err != nil {
		t.Fatal(err)
	}
	held, err := q.BeginWorkerAssignmentMigration(ctx, "task-migration", "host-a")
	if err != nil {
		t.Fatal(err)
	}
	if held.State != serve.SQLWorkerAssignmentMigrating || held.Placement != "host-a" || held.Revision != assignment.Revision+1 {
		t.Fatalf("migration hold = %+v", held)
	}
	again, err := q.BeginWorkerAssignmentMigration(ctx, "task-migration", "host-a")
	if err != nil || again.Revision != held.Revision {
		t.Fatalf("migration hold retry = %+v, %v", again, err)
	}
	if _, err := q.EnsureWorkerAssignment(ctx, "task-migration", "host-a"); !errors.Is(err, serve.ErrWorkerAssignmentMigrating) {
		t.Fatalf("held rediscovery error = %v", err)
	}
	queued := serve.Task{ID: "run-migration-hold", Agent: "task-migration", Thread: "tenant/user/migration", Placement: "host-a", Input: agent.Prompt("held")}
	if err := q.EnqueueWithWorkerAssignment(ctx, queued); !errors.Is(err, serve.ErrWorkerAssignmentMigrating) {
		t.Fatalf("held enqueue error = %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM serve_queue WHERE scope=? AND id=?`, "worker-assignment-migration-hold", queued.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("migration hold published queue row")
	}
	if _, err := q.AbortWorkerAssignmentMigration(ctx, "task-migration", "host-b"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("wrong-source abort error = %v", err)
	}
	aborted, err := q.AbortWorkerAssignmentMigration(ctx, "task-migration", "host-a")
	if err != nil {
		t.Fatal(err)
	}
	if aborted.State != serve.SQLWorkerAssignmentActive || aborted.Placement != "host-a" || aborted.Revision != held.Revision+1 {
		t.Fatalf("aborted assignment = %+v", aborted)
	}

	held, err = q.BeginWorkerAssignmentMigration(ctx, "task-migration", "host-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration", "host-b", "host-c"); !errors.Is(err, serve.ErrWorkerAssignmentConflict) {
		t.Fatalf("wrong-source completion error = %v", err)
	}
	completed, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration", "host-a", "host-b")
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != serve.SQLWorkerAssignmentActive || completed.Placement != "host-b" || completed.Revision != held.Revision+1 {
		t.Fatalf("completed migration = %+v", completed)
	}
	completedAgain, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration", "host-a", "host-b")
	if err != nil || completedAgain.Revision != completed.Revision {
		t.Fatalf("completion retry = %+v, %v", completedAgain, err)
	}

	if _, err := q.BeginWorkerAssignmentMigration(ctx, "task-migration", "host-b"); err != nil {
		t.Fatal(err)
	}
	revoked, err := q.RevokeWorkerAssignment(ctx, "task-migration")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.State != serve.SQLWorkerAssignmentRevoked || revoked.Placement != "host-b" {
		t.Fatalf("migration revoke = %+v", revoked)
	}
	if _, err := q.CompleteWorkerAssignmentMigration(ctx, "task-migration", "host-b", "host-c"); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("completion after revoke error = %v", err)
	}
}

func TestWorkerAssignmentAdmissionAppliesMigrationHoldToLocalAgents(t *testing.T) {
	ctx := context.Background()
	db := openSessionDB(t)
	q, err := serve.NewSQLQueue(db, log.SQLite, "worker-assignment-local-admission")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	reg := serve.NewRegistry()
	reg.RegisterInfo(serve.AgentInfo{Name: "task-local", Placement: "worker-domain-local"}, func(context.Context) (serve.Agent, error) { return nil, nil })
	svc, err := serve.New(serve.Config{Agents: reg, Queue: q, DisableWorkers: true, WorkerAssignmentAdmission: true})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if _, err := svc.EnqueueRun(ctx, "task-local", "tenant/user/local", agent.Prompt("first input")); err != nil {
		t.Fatal(err)
	}
	assignment, err := q.WorkerAssignment(ctx, "task-local")
	if err != nil {
		t.Fatal(err)
	}
	if assignment.State != serve.SQLWorkerAssignmentActive || assignment.Placement != "worker-domain-local" {
		t.Fatalf("first local admission assignment = %+v", assignment)
	}
	if _, err := q.BeginWorkerAssignmentMigration(ctx, "task-local", "worker-domain-local"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EnqueueRun(ctx, "task-local", "tenant/user/local", agent.Prompt("held input")); !errors.Is(err, serve.ErrWorkerAssignmentMigrating) {
		t.Fatalf("local admission bypassed migration hold: %v", err)
	}
	if _, err := q.AbortWorkerAssignmentMigration(ctx, "task-local", "worker-domain-local"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RevokeWorkerAssignment(ctx, "task-local"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EnqueueRun(ctx, "task-local", "tenant/user/local", agent.Prompt("retired input")); !errors.Is(err, serve.ErrWorkerAssignmentRevoked) {
		t.Fatalf("local admission bypassed assignment tombstone: %v", err)
	}
}
