// Package sqlite is the reference store.Store backend, backed by
// modernc.org/sqlite (pure Go, no cgo). It uses a single serialized writer
// plus a read pool, WAL mode, synchronous=FULL and busy_timeout.
package sqlite

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	_ "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/threads3/framework/internal/kernelsql"
	"github.com/threads3/framework/internal/sqlstore"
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
type Store struct{ *sqlstore.DB }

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
	// the partial unique index reports "runs.scope, runs.task_id"
	s := &Store{sqlstore.New(write, read, sqlstore.Dialect{IsBusy: isBusy, IsConstraint: isConstraint, ActiveRun: "runs.task_id"})}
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
	err := s.Writer().QueryRow(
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
	tx, err := s.Writer().Begin()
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

func isBusy(err error) bool {
	var e interface{ Code() int }
	return errors.As(err, &e) && e.Code()&0xff == sqlite3.SQLITE_BUSY
}

func isConstraint(err error) bool {
	var e interface{ Code() int }
	return errors.As(err, &e) && e.Code()&0xff == sqlite3.SQLITE_CONSTRAINT
}
