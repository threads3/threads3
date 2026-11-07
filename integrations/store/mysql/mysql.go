// Package mysql is a MySQL 8.4+ store.Store backend (prototype, design
// v0.3 "MySQL as extension validation target"). It mirrors the SQLite
// adapter's model — one serialized writer connection plus a read pool —
// and adds a GET_LOCK coordinator guard so only one engine process
// schedules against a database. Dialect notes:
//
//   - all tables use utf8mb4_0900_bin (case-sensitive, NO PAD) so ids
//     and hashes compare exactly;
//   - the "one active run per task" partial index becomes a unique index
//     over a STORED generated column that is NULL for terminal runs;
//   - the DSN must set clientFoundRows=true so CAS updates report matched
//     (not changed) rows; Open enforces it;
//   - MySQL DDL is not transactional: a fresh database is created at the
//     current schema in one pass, then stamped.
package mysql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/threads3/framework/internal/kernelsql"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// SchemaVersion is the current store schema version (equivalent to the
// SQLite adapter's v12 / Postgres v10).
const SchemaVersion = 7

const tableOpts = ` ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`

// id is the column type for identifiers that take part in keys.
const id = `VARCHAR(191)`

var schemaDDL = append([]string{
	`CREATE TABLE IF NOT EXISTS meta (
    id INT PRIMARY KEY,
    coordinator_epoch BIGINT NOT NULL,
    schema_version INT NOT NULL
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS tasks (
    scope ` + id + ` NOT NULL,
    id ` + id + ` NOT NULL,
    dispatch_policy VARCHAR(32) NOT NULL,
    queue_seq BIGINT NOT NULL,
    created_at VARCHAR(40) NOT NULL,
    updated_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS runs (
    scope ` + id + ` NOT NULL,
    id ` + id + ` NOT NULL,
    task_id ` + id + ` NOT NULL,
    previous_run_id ` + id + ` NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL,
    wait_reason VARCHAR(32) NOT NULL DEFAULT '',
    version BIGINT NOT NULL,
    owner_epoch BIGINT NOT NULL DEFAULT 0,
    turn BIGINT NOT NULL DEFAULT 0,
    definition_json LONGTEXT NOT NULL,
    definition_digest VARCHAR(128) NOT NULL,
    usage_json TEXT NOT NULL,
    result LONGTEXT NOT NULL DEFAULT (''),
    output_json LONGTEXT,
    error_code VARCHAR(64) NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT (''),
    cancel_requested INT NOT NULL DEFAULT 0,
    created_at VARCHAR(40) NOT NULL,
    updated_at VARCHAR(40) NOT NULL,
    finished_at VARCHAR(40),
    active_time_ns BIGINT NOT NULL DEFAULT 0,
    context_start_seq BIGINT NOT NULL DEFAULT 0,
    parent_run_id ` + id + ` NOT NULL DEFAULT '',
    principal VARCHAR(255) NOT NULL DEFAULT '',
    parent_call_id ` + id + ` NOT NULL DEFAULT '',
    active_task ` + id + ` AS (CASE WHEN status NOT IN ('succeeded','failed','cancelled') THEN task_id END) STORED,
    PRIMARY KEY (scope, id),
    UNIQUE KEY runs_one_active (scope, active_task),
    KEY runs_task (scope, task_id),
    KEY runs_status (status)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS messages (
    run_id ` + id + ` NOT NULL,
    seq BIGINT NOT NULL,
    message_json LONGTEXT NOT NULL,
    PRIMARY KEY (run_id, seq)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS inputs (
    scope ` + id + ` NOT NULL,
    id ` + id + ` NOT NULL,
    task_id ` + id + ` NOT NULL,
    target_run ` + id + ` NOT NULL DEFAULT '',
    mode VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    queue_seq BIGINT NOT NULL DEFAULT 0,
    payload_hash VARCHAR(128) NOT NULL,
    content_json LONGTEXT NOT NULL,
    created_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, id),
    KEY inputs_task (scope, task_id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS tool_calls (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    turn BIGINT NOT NULL,
    idx BIGINT NOT NULL,
    call_id ` + id + ` NOT NULL,
    name VARCHAR(255) NOT NULL,
    input LONGTEXT NOT NULL,
    args_hash VARCHAR(128) NOT NULL,
    effect VARCHAR(32) NOT NULL,
    idempotent INT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    attempt BIGINT NOT NULL DEFAULT 0,
    result_json LONGTEXT,
    note TEXT NOT NULL DEFAULT (''),
    updated_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, run_id, turn, idx),
    UNIQUE KEY tool_calls_call (call_id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS approvals (
    scope ` + id + ` NOT NULL,
    call_id ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    args_hash VARCHAR(128) NOT NULL,
    decision VARCHAR(32) NOT NULL,
    actor VARCHAR(255) NOT NULL DEFAULT '',
    version BIGINT NOT NULL DEFAULT 1,
    decided_at VARCHAR(40),
    expires_at VARCHAR(40),
    UNIQUE KEY approvals_call (call_id),
    KEY approvals_run (scope, run_id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS events (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    seq BIGINT NOT NULL,
    event_json LONGTEXT NOT NULL,
    PRIMARY KEY (scope, run_id, seq)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS request_keys (
    scope ` + id + ` NOT NULL,
    route ` + id + ` NOT NULL,
    req_key ` + id + ` NOT NULL,
    body_hash VARCHAR(128) NOT NULL,
    response_json LONGTEXT NOT NULL,
    PRIMARY KEY (scope, route, req_key)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS context_manifests (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    turn BIGINT NOT NULL,
    kind VARCHAR(32) NOT NULL,
    model VARCHAR(255) NOT NULL,
    context_start_seq BIGINT NOT NULL DEFAULT 0,
    last_seq BIGINT NOT NULL DEFAULT 0,
    message_count BIGINT NOT NULL DEFAULT 0,
    est_tokens BIGINT NOT NULL DEFAULT 0,
    actual_input_tokens BIGINT NOT NULL DEFAULT 0,
    kept_user_texts BIGINT NOT NULL DEFAULT 0,
    dropped_user_texts BIGINT NOT NULL DEFAULT 0,
    strategy_version VARCHAR(64) NOT NULL DEFAULT '',
    created_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, run_id, turn, kind)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS blob_refs (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    ref ` + id + ` NOT NULL,
    created_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, run_id, ref)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS resources (
    scope ` + id + ` NOT NULL,
    id ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    task_id ` + id + ` NOT NULL,
    kind VARCHAR(32) NOT NULL,
    pid BIGINT NOT NULL DEFAULT 0,
    pgid BIGINT NOT NULL DEFAULT 0,
    started_at_os VARCHAR(64) NOT NULL DEFAULT '',
    command TEXT NOT NULL DEFAULT (''),
    status VARCHAR(32) NOT NULL,
    exit_code BIGINT,
    log_path TEXT NOT NULL DEFAULT (''),
    read_offset BIGINT NOT NULL DEFAULT 0,
    created_at VARCHAR(40) NOT NULL,
    updated_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS memories (
    scope ` + id + ` NOT NULL,
    id ` + id + ` NOT NULL,
    kind VARCHAR(32) NOT NULL,
    content LONGTEXT NOT NULL,
    source VARCHAR(255) NOT NULL DEFAULT '',
    created_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS reconciliations (
    scope ` + id + ` NOT NULL,
    call_id ` + id + ` NOT NULL,
    seq BIGINT NOT NULL,
    action VARCHAR(32) NOT NULL,
    actor VARCHAR(255) NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT (''),
    source VARCHAR(64) NOT NULL DEFAULT '',
    request_id ` + id + ` NOT NULL,
    created_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, call_id, seq),
    UNIQUE KEY reconciliations_request (scope, request_id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS graph_checkpoints (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    frontier_json LONGTEXT NOT NULL,
    state_json LONGTEXT NOT NULL,
    visits_json LONGTEXT NOT NULL,
    version BIGINT NOT NULL,
    updated_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (scope, run_id)
)` + tableOpts,
	`CREATE TABLE IF NOT EXISTS graph_steps (
    scope ` + id + ` NOT NULL,
    run_id ` + id + ` NOT NULL,
    step_key ` + id + ` NOT NULL,
    node ` + id + ` NOT NULL,
    iteration BIGINT NOT NULL DEFAULT 1,
    branch ` + id + ` NOT NULL DEFAULT '',
    seq BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    call_id ` + id + ` NOT NULL DEFAULT '',
    child_run_id ` + id + ` NOT NULL DEFAULT '',
    input_json LONGTEXT,
    output_json LONGTEXT,
    error TEXT NOT NULL DEFAULT (''),
    started_at VARCHAR(40) NOT NULL,
    finished_at VARCHAR(40),
    PRIMARY KEY (scope, run_id, step_key),
    UNIQUE KEY graph_steps_seq (scope, run_id, seq)
)` + tableOpts,
}, slices.Concat(kernelsql.DDL(id, "LONGTEXT", tableOpts), // v5: kernel threads
	kernelsql.LeaseDDL(id, tableOpts),              // v6: kernel thread leases
	kernelsql.KVDDL(id, "LONGTEXT", tableOpts))...) // v7: kernel long-term store

// Store is a MySQL-backed store.Store.
type Store struct {
	write *sql.DB // single connection, serialized by mu
	read  *sql.DB
	mu    sync.Mutex
	dsn   string
}

var _ store.Store = (*Store)(nil)

// Open connects with a go-sql-driver DSN, e.g.
// "user:pass@tcp(host:3306)/threads3". clientFoundRows and a READ
// COMMITTED session are forced; the schema is created if absent.
func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("mysql dsn: %w", err)
	}
	cfg.ClientFoundRows = true
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	cfg.Params["transaction_isolation"] = "'READ-COMMITTED'"
	cfg.Params["sql_mode"] = "'STRICT_ALL_TABLES,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO'"
	norm := cfg.FormatDSN()
	write, err := sql.Open("mysql", norm)
	if err != nil {
		return nil, err
	}
	write.SetMaxOpenConns(1)
	write.SetConnMaxLifetime(30 * time.Minute)
	read, err := sql.Open("mysql", norm)
	if err != nil {
		write.Close()
		return nil, err
	}
	read.SetMaxOpenConns(8)
	s := &Store{write: write, read: read, dsn: norm}
	if err := write.PingContext(ctx); err != nil {
		s.Close()
		return nil, err
	}
	if err := s.migrate(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// migrate creates the schema on an empty database and refuses newer ones.
func (s *Store) migrate(ctx context.Context) error {
	version := 0
	err := s.write.QueryRowContext(ctx, `SELECT schema_version FROM meta WHERE id = 1`).Scan(&version)
	var me *gomysql.MySQLError
	switch {
	case err == nil:
		if version > SchemaVersion {
			return schema.Errorf(schema.CodeVersionIncompatible,
				"store schema version %d > supported %d", version, SchemaVersion)
		}
		if version == SchemaVersion {
			return nil
		}
	case errors.Is(err, sql.ErrNoRows):
	case errors.As(err, &me) && me.Number == 1146: // table doesn't exist
	default:
		return err
	}
	for _, stmt := range schemaDDL {
		if _, err := s.write.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("mysql schema: %w", err)
		}
	}
	// columns added after v1 (the CREATE TABLE statements above already
	// carry them; existing tables get them here)
	for _, c := range []struct {
		since           int
		table, col, typ string
	}{
		{2, "runs", "output_json", "LONGTEXT"},
		{3, "graph_steps", "state_json", "LONGTEXT"},
		{4, "runs", "principal", "VARCHAR(255) NOT NULL DEFAULT ''"},
	} {
		if version >= c.since {
			continue
		}
		var n int
		if err := s.write.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM information_schema.columns
			 WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, c.table, c.col).Scan(&n); err != nil {
			return fmt.Errorf("mysql schema: %w", err)
		}
		if n == 0 {
			if _, err := s.write.ExecContext(ctx,
				`ALTER TABLE `+c.table+` ADD COLUMN `+c.col+` `+c.typ); err != nil {
				return fmt.Errorf("mysql schema: %w", err)
			}
		}
	}
	_, err = s.write.ExecContext(ctx,
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 0, ?)
		 ON DUPLICATE KEY UPDATE schema_version = VALUES(schema_version)`, SchemaVersion)
	return err
}

// AcquireGuard takes the named MySQL user lock on a dedicated connection
// (coordinator guard: one scheduling process per database). lost closes
// if the connection — and with it the lock — goes away.
func (s *Store) AcquireGuard(ctx context.Context, name string) (release func(), lost <-chan struct{}, err error) {
	if len(name) > 64 { // MySQL caps user-lock names at 64 characters
		sum := sha256.Sum256([]byte(name))
		name = "threads3:" + hex.EncodeToString(sum[:])[:40]
	}
	conn, err := s.read.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?, 0)`, name).Scan(&got); err != nil {
		conn.Close()
		return nil, nil, err
	}
	if !got.Valid || got.Int64 != 1 {
		conn.Close()
		return nil, nil, schema.Errorf(schema.CodeStateConflict, "another threads3 process holds %q", name)
	}
	ch := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				var held sql.NullInt64
				err := conn.QueryRowContext(context.Background(), `SELECT IS_USED_LOCK(?) = CONNECTION_ID()`, name).Scan(&held)
				if err != nil || !held.Valid || held.Int64 != 1 {
					close(ch)
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			conn.ExecContext(context.Background(), `SELECT RELEASE_LOCK(?)`, name)
			conn.Close()
		})
	}, ch, nil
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

func (t *sqlTx) Kernel() store.KernelTx { return kernelsql.Tx{Q: t.q, MySQL: true} }

// --- blob refs ------------------------------------------------------------

type blobRefTx struct{ *sqlTx }

func (t blobRefTx) Register(ctx context.Context, scope, runID, ref string) error {
	_, err := t.q.ExecContext(ctx,
		`INSERT IGNORE INTO blob_refs (scope, run_id, ref, created_at)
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
		`INSERT IGNORE INTO context_manifests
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
		`INSERT IGNORE INTO resources (`+resourceCols+`)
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
	var me *gomysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

func isConstraint(err error) bool {
	var me *gomysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1062 || me.Number == 1452 || me.Number == 3819)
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
		`INSERT IGNORE INTO reconciliations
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
