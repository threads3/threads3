// Package sqlite is the reference store.Store backend, backed by
// modernc.org/sqlite (pure Go, no cgo). It uses a single serialized writer
// plus a read pool, WAL mode, synchronous=FULL and busy_timeout.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/threads3/framework/internal/kernelsql"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// SchemaVersion is the current store schema version. Opening a database
// with a newer version fails with schema.CodeVersionIncompatible.
const SchemaVersion = 12

// migrations[v-1] upgrades a database from version v-1 to v.
// v1 is the M0 schema; v2 adds M1a columns; v3 adds M1b tables; v4 adds
// M2a sub-agent run lineage and the resource-lease table; v5 adds M2b
// long-term memory and reconciliation audit tables; v6 adds M2c graph
// checkpoints and durable node steps.
var migrations = [][]string{
	{schemaDDLv1},
	{
		`ALTER TABLE runs ADD COLUMN active_time_ns INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE approvals ADD COLUMN expires_at TEXT`,
	},
	{
		`ALTER TABLE runs ADD COLUMN context_start_seq INTEGER NOT NULL DEFAULT 0`,
		`CREATE TABLE context_manifests (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    turn INTEGER NOT NULL,
    kind TEXT NOT NULL,
    model TEXT NOT NULL,
    context_start_seq INTEGER NOT NULL DEFAULT 0,
    last_seq INTEGER NOT NULL DEFAULT 0,
    message_count INTEGER NOT NULL DEFAULT 0,
    est_tokens INTEGER NOT NULL DEFAULT 0,
    actual_input_tokens INTEGER NOT NULL DEFAULT 0,
    kept_user_texts INTEGER NOT NULL DEFAULT 0,
    dropped_user_texts INTEGER NOT NULL DEFAULT 0,
    strategy_version TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, run_id, turn, kind)
)`,
		`CREATE TABLE blob_refs (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, run_id, ref)
)`,
	},
	{
		`ALTER TABLE runs ADD COLUMN parent_run_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE runs ADD COLUMN parent_call_id TEXT NOT NULL DEFAULT ''`,
	},
	{
		`CREATE TABLE resources (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    pid INTEGER NOT NULL DEFAULT 0,
    pgid INTEGER NOT NULL DEFAULT 0,
    started_at_os TEXT NOT NULL DEFAULT '',
    command TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    exit_code INTEGER,
    log_path TEXT NOT NULL DEFAULT '',
    read_offset INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, id)
)`,
		`CREATE TABLE memories (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    kind TEXT NOT NULL,
    content TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, id)
)`,
		`CREATE TABLE reconciliations (
    scope TEXT NOT NULL,
    call_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    action TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '',
    request_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, call_id, seq)
)`,
		`CREATE UNIQUE INDEX reconciliations_request
    ON reconciliations (scope, request_id)`,
	},
	{
		`CREATE TABLE graph_checkpoints (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    frontier_json TEXT NOT NULL,
    state_json TEXT NOT NULL,
    visits_json TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, run_id)
)`,
		`CREATE TABLE graph_steps (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    step_key TEXT NOT NULL,
    node TEXT NOT NULL,
    iteration INTEGER NOT NULL DEFAULT 1,
    branch TEXT NOT NULL DEFAULT '',
    seq INTEGER NOT NULL,
    status TEXT NOT NULL,
    call_id TEXT NOT NULL DEFAULT '',
    child_run_id TEXT NOT NULL DEFAULT '',
    input_json TEXT,
    output_json TEXT,
    error TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (scope, run_id, step_key)
)`,
		`CREATE UNIQUE INDEX graph_steps_seq ON graph_steps (scope, run_id, seq)`,
	},
	{
		`ALTER TABLE runs ADD COLUMN output_json TEXT`,
	},
	{
		`ALTER TABLE graph_steps ADD COLUMN state_json TEXT`,
	},
	{
		`ALTER TABLE runs ADD COLUMN principal TEXT NOT NULL DEFAULT ''`,
	},
	kernelsql.DDL("TEXT", "TEXT", ""),   // v10: kernel threads (checkpoints + records)
	kernelsql.LeaseDDL("TEXT", ""),      // v11: kernel thread leases
	kernelsql.KVDDL("TEXT", "TEXT", ""), // v12: kernel long-term store
}

var schemaDDLv1 = `
CREATE TABLE IF NOT EXISTS meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    coordinator_epoch INTEGER NOT NULL,
    schema_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    dispatch_policy TEXT NOT NULL,
    queue_seq INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, id)
);
CREATE TABLE IF NOT EXISTS runs (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    previous_run_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    wait_reason TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL,
    owner_epoch INTEGER NOT NULL DEFAULT 0,
    turn INTEGER NOT NULL DEFAULT 0,
    definition_json TEXT NOT NULL,
    definition_digest TEXT NOT NULL,
    usage_json TEXT NOT NULL,
    result TEXT NOT NULL DEFAULT '',
    error_code TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (scope, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS runs_one_active
    ON runs (scope, task_id)
    WHERE status NOT IN ('succeeded','failed','cancelled');
CREATE TABLE IF NOT EXISTS messages (
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    message_json TEXT NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE TABLE IF NOT EXISTS inputs (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    target_run TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL,
    status TEXT NOT NULL,
    queue_seq INTEGER NOT NULL DEFAULT 0,
    payload_hash TEXT NOT NULL,
    content_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, id)
);
CREATE TABLE IF NOT EXISTS tool_calls (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    turn INTEGER NOT NULL,
    idx INTEGER NOT NULL,
    call_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    input TEXT NOT NULL,
    args_hash TEXT NOT NULL,
    effect TEXT NOT NULL,
    idempotent INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    note TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, run_id, turn, idx)
);
CREATE TABLE IF NOT EXISTS approvals (
    scope TEXT NOT NULL,
    call_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    args_hash TEXT NOT NULL,
    decision TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    decided_at TEXT
);
CREATE TABLE IF NOT EXISTS events (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_json TEXT NOT NULL,
    PRIMARY KEY (scope, run_id, seq)
);
CREATE TABLE IF NOT EXISTS request_keys (
    scope TEXT NOT NULL,
    route TEXT NOT NULL,
    key TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    PRIMARY KEY (scope, route, key)
);
`

// Store is a SQLite-backed store.Store.
type Store struct {
	write *sql.DB // single connection, serialized by mu
	read  *sql.DB
	mu    sync.Mutex
}

var _ store.Store = (*Store)(nil)

// Open opens (or creates) a store at path. ":memory:" is supported; tests
// should prefer temporary files.
func Open(path string) (*Store, error) {
	dsn := func() string {
		return "file:" + path +
			"?_pragma=busy_timeout(5000)" +
			"&_pragma=synchronous(FULL)" +
			"&_pragma=journal_mode(WAL)" +
			"&_pragma=foreign_keys(1)"
	}
	write, err := sql.Open("sqlite", dsn()+"&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	write.SetMaxOpenConns(1)
	read, err := sql.Open("sqlite", dsn())
	if err != nil {
		write.Close()
		return nil, err
	}
	s := &Store{write: write, read: read}
	if err := s.migrate(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// migrate applies outstanding numbered migrations inside one transaction
// and refuses databases newer than SchemaVersion.
func (s *Store) migrate() error {
	version := 0
	err := s.write.QueryRow(
		`SELECT schema_version FROM meta WHERE id = 1`).Scan(&version)
	switch {
	case err == nil:
		if version > SchemaVersion {
			return schema.Errorf(schema.CodeVersionIncompatible,
				"store schema version %d > supported %d", version, SchemaVersion)
		}
	case errors.Is(err, sql.ErrNoRows):
		version = 1 // meta exists but was never stamped (v1)
	case err != nil && strings.Contains(err.Error(), "no such table"):
		version = 0 // empty database
	default:
		return err
	}
	if version == SchemaVersion {
		return nil
	}
	tx, err := s.write.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for v := version; v < SchemaVersion; v++ {
		for _, stmt := range migrations[v] {
			if _, err := tx.Exec(stmt); err != nil {
				return fmt.Errorf("migrate to v%d: %w", v+1, err)
			}
		}
	}
	if _, err := tx.Exec(
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 0, ?)
		 ON CONFLICT(id) DO UPDATE SET schema_version = excluded.schema_version`,
		SchemaVersion); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return tx.Commit()
}

// Close releases both pools.
func (s *Store) Close() error {
	err1 := s.read.Close()
	err2 := s.write.Close()
	return errors.Join(err1, err2)
}

// Transact runs fn in a single IMMEDIATE transaction on the serialized
// writer. The callback is never retried.
func (s *Store) Transact(ctx context.Context, fn func(store.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var tx *sql.Tx
	// BEGIN IMMEDIATE may hit SQLITE_BUSY before busy_timeout resolves it;
	// retry only the BEGIN, never fn.
	deadline := time.Now().Add(6 * time.Second)
	for {
		var err error
		tx, err = s.write.BeginTx(ctx, nil)
		if err == nil {
			break
		}
		if isBusy(err) && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		return err
	}

	if err := fn(&sqlTx{q: tx}); err != nil {
		tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return mapErr(err, "")
	}
	return nil
}

// Read runs fn against the read pool without the write mutex. It is an
// optional extension over store.Store for efficient read paths.
func (s *Store) Read(ctx context.Context, fn func(store.Tx) error) error {
	return fn(&sqlTx{q: s.read})
}

// ReadRun loads a run record.
func (s *Store) ReadRun(ctx context.Context, scope, runID string) (store.RunRecord, error) {
	return runTx{&sqlTx{q: s.read}}.get(ctx, scope, runID)
}

// ReadEvents loads persisted events in seq order.
func (s *Store) ReadEvents(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	return eventTx{&sqlTx{q: s.read}}.list(ctx, q)
}

// querier is satisfied by *sql.Tx and *sql.DB.
type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// sqlTx implements store.Tx over a querier.
type sqlTx struct {
	q  querier
	sp uint64 // savepoint counter
}

// Savepoint implements store.Savepointer: fn runs inside a SQLite
// savepoint so an expected error can roll back only that scope.
func (t *sqlTx) Savepoint(ctx context.Context, fn func(store.Tx) error) error {
	t.sp++
	name := fmt.Sprintf("t3_sp_%d", t.sp)
	if _, err := t.q.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return err
	}
	if err := fn(t); err != nil {
		if _, rerr := t.q.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+name); rerr != nil {
			return rerr
		}
		_, _ = t.q.ExecContext(ctx, "RELEASE SAVEPOINT "+name)
		return err
	}
	_, err := t.q.ExecContext(ctx, "RELEASE SAVEPOINT "+name)
	return err
}

func (t *sqlTx) Meta() store.MetaTx          { return metaTx{t} }
func (t *sqlTx) Tasks() store.TaskTx         { return taskTx{t} }
func (t *sqlTx) Runs() store.RunTx           { return runTx{t} }
func (t *sqlTx) Messages() store.MessageTx   { return msgTx{t} }
func (t *sqlTx) Inputs() store.InputTx       { return inputTx{t} }
func (t *sqlTx) Calls() store.CallTx         { return callTx{t} }
func (t *sqlTx) Approvals() store.ApprovalTx { return approvalTx{t} }
func (t *sqlTx) Events() store.EventTx       { return eventTx{t} }
func (t *sqlTx) Requests() store.RequestTx   { return requestTx{t} }
func (t *sqlTx) BlobRefs() store.BlobRefTx   { return blobRefTx{t} }
func (t *sqlTx) Manifests() store.ManifestTx { return manifestTx{t} }
func (t *sqlTx) Resources() store.ResourceTx { return resourceTx{t} }
func (t *sqlTx) Memories() store.MemoryTx    { return memoryTx{t} }
func (t *sqlTx) Reconciliations() store.ReconciliationTx {
	return reconciliationTx{t}
}
func (t *sqlTx) Graph() store.GraphTx { return graphTx{t} }

func (t *sqlTx) Kernel() store.KernelTx { return kernelsql.Tx{Q: t.q} }

// --- blob refs ------------------------------------------------------------

type blobRefTx struct{ *sqlTx }

func (t blobRefTx) Register(ctx context.Context, scope, runID, ref string) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT OR IGNORE INTO blob_refs (scope, run_id, ref, created_at)
		 VALUES (?,?,?,?)`,
		scope, runID, ref, tstr(time.Now()))
	return err
}

func (t blobRefTx) HasForTask(ctx context.Context, scope, runID, ref string) (bool, error) {
	var n int
	err := t.q.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM blob_refs b
		 JOIN runs r ON r.scope = b.scope AND r.id = b.run_id
		 WHERE b.scope = ? AND b.ref = ? AND r.task_id = (
		     SELECT task_id FROM runs WHERE scope = ? AND id = ?)`,
		scope, ref, scope, runID).Scan(&n)
	return n > 0, err
}

// --- context manifests -----------------------------------------------------

type manifestTx struct{ *sqlTx }

func (t manifestTx) Insert(ctx context.Context, rec *store.ManifestRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT OR IGNORE INTO context_manifests
		 (scope, run_id, turn, kind, model, context_start_seq, last_seq,
		  message_count, est_tokens, actual_input_tokens,
		  kept_user_texts, dropped_user_texts, strategy_version, created_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.RunID, rec.Turn, rec.Kind, rec.Model,
		rec.ContextStartSeq, rec.LastSeq, rec.MessageCount, rec.EstTokens,
		rec.ActualInputTokens, rec.KeptUserTexts, rec.DroppedUserTexts,
		rec.StrategyVersion, tstr(rec.CreatedAt))
	return err
}

func (t manifestTx) ListByRun(ctx context.Context, scope, runID string) ([]store.ManifestRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT turn, kind, model, context_start_seq, last_seq, message_count,
		        est_tokens, actual_input_tokens, kept_user_texts,
		        dropped_user_texts, strategy_version, created_at
		 FROM context_manifests WHERE scope=? AND run_id=?
		 ORDER BY turn, kind`, scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ManifestRecord
	for rows.Next() {
		var m store.ManifestRecord
		var created string
		if err := rows.Scan(&m.Turn, &m.Kind, &m.Model,
			&m.ContextStartSeq, &m.LastSeq, &m.MessageCount,
			&m.EstTokens, &m.ActualInputTokens, &m.KeptUserTexts,
			&m.DroppedUserTexts, &m.StrategyVersion, &created); err != nil {
			return nil, err
		}
		m.Scope, m.RunID, m.CreatedAt = scope, runID, ptime(created)
		out = append(out, m)
	}
	return out, rows.Err()
}

// --- resources --------------------------------------------------------------

type resourceTx struct{ *sqlTx }

const resourceCols = `scope, id, run_id, task_id, kind, pid, pgid,
	started_at_os, command, status, exit_code, log_path, read_offset,
	created_at, updated_at`

func (t resourceTx) scan(row interface{ Scan(...any) error }) (store.ResourceRecord, error) {
	var r store.ResourceRecord
	var exitCode *int64
	var created, updated string
	err := row.Scan(&r.Scope, &r.ID, &r.RunID, &r.TaskID, &r.Kind,
		&r.PID, &r.PGID, &r.StartedAtOS, &r.Command, &r.Status,
		&exitCode, &r.LogPath, &r.ReadOffset, &created, &updated)
	if err != nil {
		return r, err
	}
	if exitCode != nil {
		c := int(*exitCode)
		r.ExitCode = &c
	}
	r.CreatedAt, r.UpdatedAt = ptime(created), ptime(updated)
	return r, nil
}

func (t resourceTx) Insert(ctx context.Context, rec *store.ResourceRecord) error {
	var exit *int64
	if rec.ExitCode != nil {
		v := int64(*rec.ExitCode)
		exit = &v
	}
	_, err := t.q.ExecContext(ctx,
		`INSERT OR IGNORE INTO resources (`+resourceCols+`)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.ID, rec.RunID, rec.TaskID, rec.Kind,
		rec.PID, rec.PGID, rec.StartedAtOS, rec.Command, rec.Status,
		exit, rec.LogPath, rec.ReadOffset,
		tstr(rec.CreatedAt), tstr(rec.UpdatedAt))
	return err
}

func (t resourceTx) Get(ctx context.Context, scope, id string) (store.ResourceRecord, error) {
	r, err := t.scan(t.q.QueryRowContext(ctx,
		`SELECT `+resourceCols+` FROM resources WHERE scope = ? AND id = ?`,
		scope, id))
	if err != nil {
		return r, mapErr(err, "resource "+id)
	}
	return r, nil
}

func (t resourceTx) Update(ctx context.Context, rec *store.ResourceRecord) error {
	var exit *int64
	if rec.ExitCode != nil {
		v := int64(*rec.ExitCode)
		exit = &v
	}
	res, err := t.q.ExecContext(ctx,
		`UPDATE resources SET run_id=?, task_id=?, kind=?, pid=?, pgid=?,
		   started_at_os=?, command=?, status=?, exit_code=?, log_path=?,
		   read_offset=?, created_at=?, updated_at=?
		 WHERE scope=? AND id=?`,
		rec.RunID, rec.TaskID, rec.Kind, rec.PID, rec.PGID,
		rec.StartedAtOS, rec.Command, rec.Status, exit, rec.LogPath,
		rec.ReadOffset, tstr(rec.CreatedAt), tstr(rec.UpdatedAt),
		rec.Scope, rec.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return notFound("resource " + rec.ID)
	}
	return nil
}

func (t resourceTx) list(ctx context.Context, where string, args ...any) ([]store.ResourceRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT `+resourceCols+` FROM resources WHERE `+where+` ORDER BY created_at, id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ResourceRecord
	for rows.Next() {
		r, err := t.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t resourceTx) ListByRun(ctx context.Context, scope, runID string, status []string) ([]store.ResourceRecord, error) {
	if len(status) == 0 {
		return t.list(ctx, `scope = ? AND run_id = ?`, scope, runID)
	}
	args := append([]any{scope, runID}, inArgs(status)...)
	return t.list(ctx, `scope = ? AND run_id = ? AND status IN (`+inList(status)+`)`, args...)
}

func (t resourceTx) ListByStatus(ctx context.Context, scope string, status []string) ([]store.ResourceRecord, error) {
	if len(status) == 0 {
		if scope == "" {
			return t.list(ctx, `1 = 1`)
		}
		return t.list(ctx, `scope = ?`, scope)
	}
	if scope == "" {
		return t.list(ctx, `status IN (`+inList(status)+`)`, inArgs(status)...)
	}
	args := append([]any{scope}, inArgs(status)...)
	return t.list(ctx, `scope = ? AND status IN (`+inList(status)+`)`, args...)
}

// --- helpers --------------------------------------------------------------

func isBusy(err error) bool {
	var e interface{ Code() int }
	if errors.As(err, &e) {
		return e.Code()&0xff == sqlite3.SQLITE_BUSY
	}
	return false
}

func isConstraint(err error) bool {
	var e interface{ Code() int }
	if errors.As(err, &e) {
		return e.Code()&0xff == sqlite3.SQLITE_CONSTRAINT
	}
	return false
}

func mapErr(err error, notFoundWhat string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) && notFoundWhat != "" {
		return schema.Errorf(schema.CodeNotFound, "%s not found", notFoundWhat)
	}
	return err
}

func notFound(what string) error {
	return schema.Errorf(schema.CodeNotFound, "%s not found", what)
}

// tstrLayout is fixed-width (always 9 fractional digits) so stored
// timestamps sort lexicographically in time order; RFC3339Nano trims
// trailing zeros, which breaks ORDER BY on the text column.
const tstrLayout = "2006-01-02T15:04:05.000000000Z07:00"

func tstr(t time.Time) string { return t.UTC().Format(tstrLayout) }

func ptime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

func ptstr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := tstr(*t)
	return &s
}

func ppt(s *string) *time.Time {
	if s == nil || *s == "" {
		return nil
	}
	t := ptime(*s)
	return &t
}

// jnull encodes a raw JSON value as TEXT or NULL when empty.
func jnull(v json.RawMessage) any {
	if len(v) == 0 {
		return nil
	}
	return string(v)
}

func jmust(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func junmarshal(s string, v any) {
	if s != "" {
		json.Unmarshal([]byte(s), v)
	}
}

func inList(ss []string) string {
	q := make([]string, len(ss))
	for i := range ss {
		q[i] = "?"
	}
	return strings.Join(q, ",")
}

func inArgs(ss []string) []any {
	a := make([]any, len(ss))
	for i, s := range ss {
		a[i] = s
	}
	return a
}

// --- meta -----------------------------------------------------------------

type metaTx struct{ *sqlTx }

func (t metaTx) SchemaVersion(ctx context.Context) (int, error) {
	var v int
	err := t.q.QueryRowContext(ctx,
		`SELECT schema_version FROM meta WHERE id = 1`).Scan(&v)
	return v, err
}

func (t metaTx) Epoch(ctx context.Context) (int64, error) {
	var v int64
	err := t.q.QueryRowContext(ctx,
		`SELECT coordinator_epoch FROM meta WHERE id = 1`).Scan(&v)
	return v, err
}

func (t metaTx) NextEpoch(ctx context.Context) (int64, error) {
	if _, err := t.q.ExecContext(ctx,
		`UPDATE meta SET coordinator_epoch = coordinator_epoch + 1 WHERE id = 1`); err != nil {
		return 0, err
	}
	return t.Epoch(ctx)
}

// --- memories -------------------------------------------------------------

type memoryTx struct{ *sqlTx }

func (t memoryTx) Insert(ctx context.Context, rec *store.MemoryRecord) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO memories (scope, id, kind, content, source, created_at)
		 VALUES (?,?,?,?,?,?)`,
		rec.Scope, rec.ID, rec.Kind, rec.Content, rec.Source,
		tstr(rec.CreatedAt))
	return err
}

func (t memoryTx) Get(ctx context.Context, scope, id string) (store.MemoryRecord, error) {
	var r store.MemoryRecord
	var created string
	err := t.q.QueryRowContext(ctx,
		`SELECT kind, content, source, created_at FROM memories
		 WHERE scope = ? AND id = ?`, scope, id).
		Scan(&r.Kind, &r.Content, &r.Source, &created)
	if err == sql.ErrNoRows {
		return r, schema.Errorf(schema.CodeNotFound, "memory %s", id)
	}
	if err != nil {
		return r, err
	}
	r.Scope, r.ID, r.CreatedAt = scope, id, ptime(created)
	return r, nil
}

func (t memoryTx) Delete(ctx context.Context, scope, id string) error {
	res, err := t.q.ExecContext(ctx,
		`DELETE FROM memories WHERE scope = ? AND id = ?`, scope, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return schema.Errorf(schema.CodeNotFound, "memory %s", id)
	}
	return nil
}

func (t memoryTx) List(ctx context.Context, scope, kind string) ([]store.MemoryRecord, error) {
	var rows *sql.Rows
	var err error
	if kind == "" {
		rows, err = t.q.QueryContext(ctx,
			`SELECT id, kind, content, source, created_at FROM memories
			 WHERE scope = ? ORDER BY created_at DESC, id DESC`, scope)
	} else {
		rows, err = t.q.QueryContext(ctx,
			`SELECT id, kind, content, source, created_at FROM memories
			 WHERE scope = ? AND kind = ? ORDER BY created_at DESC, id DESC`,
			scope, kind)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.MemoryRecord
	for rows.Next() {
		var r store.MemoryRecord
		var created string
		if err := rows.Scan(&r.ID, &r.Kind, &r.Content, &r.Source, &created); err != nil {
			return nil, err
		}
		r.Scope, r.CreatedAt = scope, ptime(created)
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- reconciliations ------------------------------------------------------

type reconciliationTx struct{ *sqlTx }

func (t reconciliationTx) Dedupe(ctx context.Context, rec *store.ReconciliationRecord) (store.ReconciliationRecord, bool, error) {
	if rec.RequestID == "" {
		return *rec, false, schema.Errorf(schema.CodeInvalidInput,
			"reconciliation request_id required")
	}
	var seq int64
	if err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM reconciliations
		 WHERE scope = ? AND call_id = ?`, rec.Scope, rec.CallID).Scan(&seq); err != nil {
		return *rec, false, err
	}
	rec.Seq = seq
	res, err := t.q.ExecContext(ctx,
		`INSERT OR IGNORE INTO reconciliations
		 (scope, call_id, seq, action, actor, note, source, request_id, created_at)
		 VALUES (?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.CallID, rec.Seq, rec.Action, rec.Actor, rec.Note,
		rec.Source, rec.RequestID, tstr(rec.CreatedAt))
	if err != nil {
		return *rec, false, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return *rec, true, nil
	}
	var existing store.ReconciliationRecord
	var created string
	err = t.q.QueryRowContext(ctx,
		`SELECT call_id, seq, action, actor, note, source, created_at
		 FROM reconciliations WHERE scope = ? AND request_id = ?`,
		rec.Scope, rec.RequestID).
		Scan(&existing.CallID, &existing.Seq, &existing.Action, &existing.Actor,
			&existing.Note, &existing.Source, &created)
	if err != nil {
		return *rec, false, err
	}
	existing.Scope, existing.RequestID, existing.CreatedAt =
		rec.Scope, rec.RequestID, ptime(created)
	return existing, false, nil
}

func (t reconciliationTx) List(ctx context.Context, scope, callID string) ([]store.ReconciliationRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT seq, action, actor, note, source, request_id, created_at
		 FROM reconciliations WHERE scope = ? AND call_id = ?
		 ORDER BY seq`, scope, callID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ReconciliationRecord
	for rows.Next() {
		var r store.ReconciliationRecord
		var created string
		if err := rows.Scan(&r.Seq, &r.Action, &r.Actor, &r.Note, &r.Source,
			&r.RequestID, &created); err != nil {
			return nil, err
		}
		r.Scope, r.CallID, r.CreatedAt = scope, callID, ptime(created)
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- graph ------------------------------------------------------------------

type graphTx struct{ *sqlTx }

func (t graphTx) PutCheckpoint(ctx context.Context, rec *store.GraphCheckpointRecord, expected int64) error {
	frontier, _ := json.Marshal(rec.Frontier)
	state, _ := json.Marshal(rec.State)
	visits, _ := json.Marshal(rec.Visits)
	if expected == 0 {
		_, err := t.q.ExecContext(ctx,
			`INSERT INTO graph_checkpoints
			 (scope, run_id, frontier_json, state_json, visits_json, version, updated_at)
			 VALUES (?,?,?,?,?,1,?)`,
			rec.Scope, rec.RunID, frontier, state, visits, tstr(rec.UpdatedAt))
		return err
	}
	res, err := t.q.ExecContext(ctx,
		`UPDATE graph_checkpoints
		 SET frontier_json=?, state_json=?, visits_json=?, version=?, updated_at=?
		 WHERE scope=? AND run_id=? AND version=?`,
		frontier, state, visits, expected+1, tstr(rec.UpdatedAt),
		rec.Scope, rec.RunID, expected)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return schema.Errorf(schema.CodeStateConflict,
			"graph checkpoint conflict for run %s", rec.RunID)
	}
	return nil
}

func (t graphTx) GetCheckpoint(ctx context.Context, scope, runID string) (store.GraphCheckpointRecord, error) {
	var r store.GraphCheckpointRecord
	var frontier, state, visits, updated string
	err := t.q.QueryRowContext(ctx,
		`SELECT frontier_json, state_json, visits_json, version, updated_at
		 FROM graph_checkpoints WHERE scope=? AND run_id=?`, scope, runID).
		Scan(&frontier, &state, &visits, &r.Checkpoint, &updated)
	if err != nil {
		return r, mapErr(err, "graph checkpoint")
	}
	r.Scope, r.RunID, r.UpdatedAt = scope, runID, ptime(updated)
	_ = json.Unmarshal([]byte(frontier), &r.Frontier)
	_ = json.Unmarshal([]byte(state), &r.State)
	_ = json.Unmarshal([]byte(visits), &r.Visits)
	return r, nil
}

func (t graphTx) InsertStep(ctx context.Context, rec *store.GraphStepRecord) error {
	var seq int64
	if err := t.q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM graph_steps
		 WHERE scope=? AND run_id=?`, rec.Scope, rec.RunID).Scan(&seq); err != nil {
		return err
	}
	rec.Seq = seq
	_, err := t.q.ExecContext(ctx,
		`INSERT INTO graph_steps
		 (scope, run_id, step_key, node, iteration, branch, seq, status, call_id,
		  child_run_id, input_json, output_json, error, started_at, finished_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.Scope, rec.RunID, rec.StepKey, rec.Node, rec.Iteration, rec.Branch,
		rec.Seq, rec.Status, rec.CallID, rec.ChildRunID,
		jstrOrNil(rec.Input), jstrOrNil(rec.Output), rec.Error,
		tstr(rec.StartedAt), tstrPtr(rec.FinishedAt))
	return err
}

func (t graphTx) UpdateStep(ctx context.Context, rec *store.GraphStepRecord) error {
	res, err := t.q.ExecContext(ctx,
		`UPDATE graph_steps SET status=?, call_id=?, child_run_id=?, output_json=?,
		 error=?, finished_at=?, state_json=?
		 WHERE scope=? AND run_id=? AND step_key=?`,
		rec.Status, rec.CallID, rec.ChildRunID, jstrOrNil(rec.Output),
		rec.Error, tstrPtr(rec.FinishedAt), jstrOrNil(rec.State),
		rec.Scope, rec.RunID, rec.StepKey)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return notFound("graph step " + rec.StepKey)
	}
	return nil
}

func (t graphTx) GetStep(ctx context.Context, scope, runID, stepKey string) (store.GraphStepRecord, error) {
	var r store.GraphStepRecord
	var input, output, finished, state sql.NullString
	var started string
	err := t.q.QueryRowContext(ctx,
		`SELECT node, iteration, branch, seq, status, call_id, child_run_id,
		 input_json, output_json, error, started_at, finished_at, state_json
		 FROM graph_steps WHERE scope=? AND run_id=? AND step_key=?`,
		scope, runID, stepKey).
		Scan(&r.Node, &r.Iteration, &r.Branch, &r.Seq, &r.Status, &r.CallID,
			&r.ChildRunID, &input, &output, &r.Error, &started, &finished, &state)
	if err != nil {
		return r, mapErr(err, "graph step")
	}
	r.Scope, r.RunID, r.StepKey = scope, runID, stepKey
	r.StartedAt = ptime(started)
	r.FinishedAt = ptimePtr(finished)
	r.Input, r.Output, r.State = nullJSON(input), nullJSON(output), nullJSON(state)
	return r, nil
}

func (t graphTx) ListSteps(ctx context.Context, scope, runID string) ([]store.GraphStepRecord, error) {
	rows, err := t.q.QueryContext(ctx,
		`SELECT step_key, node, iteration, branch, seq, status, call_id,
		 child_run_id, input_json, output_json, error, started_at, finished_at, state_json
		 FROM graph_steps WHERE scope=? AND run_id=? ORDER BY seq`,
		scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.GraphStepRecord
	for rows.Next() {
		var r store.GraphStepRecord
		var input, output, finished, state sql.NullString
		var started string
		if err := rows.Scan(&r.StepKey, &r.Node, &r.Iteration, &r.Branch,
			&r.Seq, &r.Status, &r.CallID, &r.ChildRunID, &input, &output,
			&r.Error, &started, &finished, &state); err != nil {
			return nil, err
		}
		r.Scope, r.RunID = scope, runID
		r.StartedAt = ptime(started)
		r.FinishedAt = ptimePtr(finished)
		r.Input, r.Output, r.State = nullJSON(input), nullJSON(output), nullJSON(state)
		out = append(out, r)
	}
	return out, rows.Err()
}

func tstrPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return tstr(*t)
}

func ptimePtr(s sql.NullString) *time.Time {
	if !s.Valid {
		return nil
	}
	t := ptime(s.String)
	return &t
}

func jstrOrNil(v json.RawMessage) any {
	if len(v) == 0 {
		return nil
	}
	return string(v)
}

func nullJSON(s sql.NullString) json.RawMessage {
	if !s.Valid {
		return nil
	}
	return json.RawMessage(s.String)
}
