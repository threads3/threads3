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
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/threads3/framework/internal/kernelsql"
	"github.com/threads3/framework/internal/sqlstore"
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
	*sqlstore.DB
	dsn string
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
	s := &Store{DB: sqlstore.New(write, read, sqlstore.Dialect{MySQL: true, IsBusy: isBusy, IsConstraint: isConstraint,
		ActiveRun: "runs_one_active"}), dsn: norm}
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
	err := s.Writer().QueryRowContext(ctx, `SELECT schema_version FROM meta WHERE id = 1`).Scan(&version)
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
		if _, err := s.Writer().ExecContext(ctx, stmt); err != nil {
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
		if err := s.Writer().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM information_schema.columns
			 WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, c.table, c.col).Scan(&n); err != nil {
			return fmt.Errorf("mysql schema: %w", err)
		}
		if n == 0 {
			if _, err := s.Writer().ExecContext(ctx,
				`ALTER TABLE `+c.table+` ADD COLUMN `+c.col+` `+c.typ); err != nil {
				return fmt.Errorf("mysql schema: %w", err)
			}
		}
	}
	_, err = s.Writer().ExecContext(ctx,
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
	conn, err := s.Reader().Conn(ctx)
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

func isBusy(err error) bool {
	var me *gomysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

func isConstraint(err error) bool {
	var me *gomysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1062 || me.Number == 1452 || me.Number == 3819)
}
