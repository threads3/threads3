// Package postgres is a store.Store backend backed by PostgreSQL via
// pgx/v5. Unlike the SQLite adapter it faces real concurrent writers:
// Transact retries serialization/deadlock failures, so callbacks must be
// retry-safe (pure DB work — the runtime's are).
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/store/kernelsql"
)

// SchemaVersion is the current store schema version. Opening a database
// with a newer version fails with schema.CodeVersionIncompatible.
const SchemaVersion = 2

// migrations[v-1] upgrades a database from version v-1 to v; v1 is the
// whole schema.
var migrations = [][]string{slices.Concat([]string{schemaDDL},
	kernelsql.DDL("TEXT", "TEXT", ""),
	kernelsql.LeaseDDL("TEXT", ""),
	kernelsql.KVDDL("TEXT", "TEXT", "")),
	// v2: long-term store item expiry (kvstore TTL)
	kernelsql.KVTTLDDL()}

const schemaDDL = `
CREATE TABLE IF NOT EXISTS meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    coordinator_epoch BIGINT NOT NULL,
    schema_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    dispatch_policy TEXT NOT NULL,
    queue_seq BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, id)
);
CREATE TABLE IF NOT EXISTS runs (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    previous_run_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    wait_reason TEXT NOT NULL DEFAULT '',
    version BIGINT NOT NULL,
    owner_epoch BIGINT NOT NULL DEFAULT 0,
    turn INTEGER NOT NULL DEFAULT 0,
    definition_json TEXT NOT NULL,
    definition_digest TEXT NOT NULL,
    usage_json TEXT NOT NULL,
    active_time_ns BIGINT NOT NULL DEFAULT 0,
    result TEXT NOT NULL DEFAULT '',
    error_code TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    context_start_seq BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    parent_run_id TEXT NOT NULL DEFAULT '',
    parent_call_id TEXT NOT NULL DEFAULT '',
    output_json JSONB,
    principal TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (scope, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS runs_one_active
    ON runs (scope, task_id)
    WHERE status NOT IN ('succeeded','failed','cancelled');
CREATE TABLE IF NOT EXISTS messages (
    run_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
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
    queue_seq BIGINT NOT NULL DEFAULT 0,
    payload_hash TEXT NOT NULL,
    content_json TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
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
    idempotent BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    note TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, run_id, turn, idx)
);
CREATE TABLE IF NOT EXISTS approvals (
    scope TEXT NOT NULL,
    call_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    args_hash TEXT NOT NULL,
    decision TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT '',
    version BIGINT NOT NULL DEFAULT 1,
    expires_at TIMESTAMPTZ,
    decided_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS events (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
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
CREATE TABLE IF NOT EXISTS context_manifests (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    turn INTEGER NOT NULL,
    kind TEXT NOT NULL,
    model TEXT NOT NULL,
    context_start_seq BIGINT NOT NULL DEFAULT 0,
    last_seq BIGINT NOT NULL DEFAULT 0,
    message_count INTEGER NOT NULL DEFAULT 0,
    est_tokens BIGINT NOT NULL DEFAULT 0,
    actual_input_tokens BIGINT NOT NULL DEFAULT 0,
    kept_user_texts INTEGER NOT NULL DEFAULT 0,
    dropped_user_texts INTEGER NOT NULL DEFAULT 0,
    strategy_version TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, run_id, turn, kind)
);
CREATE TABLE IF NOT EXISTS blob_refs (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, run_id, ref)
);
CREATE TABLE resources (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    pid BIGINT NOT NULL DEFAULT 0,
    pgid BIGINT NOT NULL DEFAULT 0,
    started_at_os TEXT NOT NULL DEFAULT '',
    command TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    exit_code INTEGER,
    log_path TEXT NOT NULL DEFAULT '',
    read_offset BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, id)
);
CREATE TABLE memories (
    scope TEXT NOT NULL,
    id TEXT NOT NULL,
    kind TEXT NOT NULL,
    content TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, id)
);
CREATE TABLE reconciliations (
    scope TEXT NOT NULL,
    call_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    action TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '',
    request_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, call_id, seq)
);
CREATE UNIQUE INDEX reconciliations_request
    ON reconciliations (scope, request_id);
CREATE TABLE graph_checkpoints (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    frontier_json TEXT NOT NULL,
    state_json TEXT NOT NULL,
    visits_json TEXT NOT NULL,
    version BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, run_id)
);
CREATE TABLE graph_steps (
    scope TEXT NOT NULL,
    run_id TEXT NOT NULL,
    step_key TEXT NOT NULL,
    node TEXT NOT NULL,
    iteration BIGINT NOT NULL DEFAULT 1,
    branch TEXT NOT NULL DEFAULT '',
    seq BIGINT NOT NULL,
    status TEXT NOT NULL,
    call_id TEXT NOT NULL DEFAULT '',
    child_run_id TEXT NOT NULL DEFAULT '',
    input_json TEXT,
    output_json TEXT,
    error TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    state_json JSONB,
    PRIMARY KEY (scope, run_id, step_key)
);
CREATE UNIQUE INDEX graph_steps_seq ON graph_steps (scope, run_id, seq);
`

// Store is a PostgreSQL-backed store.Store.
type Store struct {
	pool *pgxpool.Pool
	// sqldb is the lazy database/sql bridge for the session store
	sqldb     *sql.DB
	sqldbOnce sync.Once
	// liveMu guards the lazy engine_epochs DDL (liveness.go)
	liveMu  sync.Mutex
	liveDDL bool
	// vec: pgvector is available and kernel_store has its embedding
	// column (semantic kernel store search runs in the database)
	vec bool
}

var _ store.Store = (*Store)(nil)

// Open connects to dsn, applies pending migrations and returns the store.
func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return OpenConfig(ctx, cfg)
}

// OpenConfig is Open for callers that already hold a parsed pool config
// (e.g. to pin runtime params like search_path, which ConnString does
// not serialize back).
func OpenConfig(ctx context.Context, cfg *pgxpool.Config) (*Store, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	s := &Store{pool: pool}
	if err := s.migrate(ctx); err != nil {
		s.Close()
		return nil, err
	}
	s.vec = s.enableVectors(ctx)
	return s, nil
}

// VectorSearch reports whether kernel store semantic search runs in the
// database (pgvector).
func (s *Store) VectorSearch() bool { return s.vec }

// SQLDB exposes the pool through database/sql for the session log store
// (session.NewSQL): pgxpool does not implement database/sql interfaces,
// so the bridge reuses the pool's connections — no second pool, no extra
// configuration. The returned handle shares the store's lifetime: do not
// Close it independently.
func (s *Store) SQLDB() (*sql.DB, session.SQLDialect) {
	s.sqldbOnce.Do(func() {
		s.sqldb = stdlib.OpenDBFromPool(s.pool)
	})
	return s.sqldb, session.Postgres
}

// enableVectors adds kernel_store.embedding (pgvector, no fixed
// dimensions) when the extension is installed or can be created; without
// it semantic search ranks in process as on the other stores. Rows written
// before get their embedding from the stored JSON vector.
func (s *Store) enableVectors(ctx context.Context) bool {
	if _, err := s.pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector`); err != nil {
		var ok bool
		if s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')`).Scan(&ok) != nil || !ok {
			return false
		}
	}
	var has bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'kernel_store' AND column_name = 'embedding')`).Scan(&has); err != nil {
		return false
	}
	if !has {
		if _, err := s.pool.Exec(ctx, `ALTER TABLE kernel_store ADD COLUMN IF NOT EXISTS embedding vector`); err != nil {
			return false
		}
		_, _ = s.pool.Exec(ctx, `UPDATE kernel_store SET embedding = vector::vector WHERE vector LIKE '[%' AND embedding IS NULL`)
	}
	return true
}

// migrate applies outstanding numbered migrations inside one transaction
// and refuses databases newer than SchemaVersion.
func (s *Store) migrate(ctx context.Context) error {
	version := 0
	err := s.pool.QueryRow(ctx,
		`SELECT schema_version FROM meta WHERE id = 1`).Scan(&version)
	switch {
	case err == nil:
		if version > SchemaVersion {
			return schema.Errorf(schema.CodeVersionIncompatible,
				"store schema version %d > supported %d", version, SchemaVersion)
		}
	case isPGCode(err, "42P01"): // undefined_table: empty database
		version = 0
	default:
		return err
	}
	if version == SchemaVersion {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	for v := version; v < SchemaVersion; v++ {
		for _, stmt := range migrations[v] {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("migrate to v%d: %w", v+1, err)
			}
		}
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO meta (id, coordinator_epoch, schema_version) VALUES (1, 0, $1)
		 ON CONFLICT (id) DO UPDATE SET schema_version = EXCLUDED.schema_version`,
		SchemaVersion); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return tx.Commit(ctx)
}

// Close releases the connection pool.
func (s *Store) Close() error {
	s.pool.Close()
	return nil
}

// maxTxAttempts bounds serialization/deadlock retries. Callbacks passed
// to Transact must be retry-safe (they may be run more than once).
const maxTxAttempts = 3

// Transact runs fn in a single READ COMMITTED transaction. Serialization
// failures (40001) and deadlocks (40P01) are retried in a fresh
// transaction up to maxTxAttempts, then returned as
// schema.CodeTransactionConflict.
func (s *Store) Transact(ctx context.Context, fn func(store.Tx) error) error {
	var err error
	for attempt := 0; attempt < maxTxAttempts; attempt++ {
		err = s.transactOnce(ctx, fn)
		if !isSerialization(err) {
			return err
		}
	}
	return schema.Wrap(err, schema.CodeTransactionConflict,
		"transaction conflict after %d attempts", maxTxAttempts)
}

func (s *Store) transactOnce(ctx context.Context, fn func(store.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	if err := fn(&sqlTx{q: tx, vec: s.vec}); err != nil {
		tx.Rollback(ctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return nil
}

// Read runs fn inside a read-only transaction. It is an optional
// extension over store.Store for efficient read paths.
func (s *Store) Read(ctx context.Context, fn func(store.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	return fn(&sqlTx{q: tx, vec: s.vec})
}

// ReadRun loads a run record.
func (s *Store) ReadRun(ctx context.Context, scope, runID string) (store.RunRecord, error) {
	var r store.RunRecord
	err := s.Read(ctx, func(tx store.Tx) error {
		var err error
		r, err = tx.Runs().Get(ctx, scope, runID)
		return err
	})
	return r, err
}

// ReadEvents loads persisted events in seq order.
func (s *Store) ReadEvents(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	var out []schema.Event
	err := s.Read(ctx, func(tx store.Tx) error {
		var err error
		out, err = tx.Events().List(ctx, q)
		return err
	})
	return out, err
}

// AcquireGuard takes a PostgreSQL advisory lock keyed by instance on a
// dedicated connection — the server-side counterpart of the local file
// lock: exactly one process may coordinate a given instance. It fails
// with schema.CodeStateConflict when already held. The returned channel
// is closed when the lock is lost (connection failure), which callers
// use to stop dispatching; release drops the lock and frees the
// connection.
func (s *Store) AcquireGuard(ctx context.Context, instance string) (release func(), lost <-chan struct{}, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	var ok bool
	err = conn.QueryRow(ctx,
		`SELECT pg_try_advisory_lock(hashtext($1)::bigint)`, instance).Scan(&ok)
	if err != nil {
		conn.Release()
		return nil, nil, err
	}
	if !ok {
		conn.Release()
		return nil, nil, schema.Errorf(schema.CodeStateConflict,
			"instance %q is already coordinated by another process", instance)
	}
	lostCh := make(chan struct{})
	done := make(chan struct{})
	var mu sync.Mutex
	released := false // conn handed back (lost or released): never touch it again
	go func() {
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := conn.Ping(pctx)
				cancel()
				if err != nil {
					mu.Lock()
					if !released {
						released = true
						close(lostCh)
						conn.Release()
					}
					mu.Unlock()
					return
				}
			}
		}
	}()
	var once sync.Once
	release = func() {
		once.Do(func() {
			close(done)
			mu.Lock()
			defer mu.Unlock()
			if released {
				return
			}
			released = true
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = conn.Exec(ctx,
				`SELECT pg_advisory_unlock(hashtext($1)::bigint)`, instance)
			conn.Release()
		})
	}
	return release, lostCh, nil
}

// querier is satisfied by pgx.Tx and *pgxpool.Pool.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// sqlTx implements store.Tx over a querier.
type sqlTx struct {
	q   querier
	sp  uint64 // savepoint counter
	vec bool   // Store.vec
}

// Savepoint implements store.Savepointer: fn runs inside a savepoint so
// an expected error (e.g. a task_busy unique violation) rolls back only
// that scope instead of aborting the whole transaction.
func (t *sqlTx) Savepoint(ctx context.Context, fn func(store.Tx) error) error {
	t.sp++
	name := fmt.Sprintf("t3_sp_%d", t.sp)
	if _, err := t.q.Exec(ctx, "SAVEPOINT "+name); err != nil {
		return err
	}
	if err := fn(t); err != nil {
		if _, rerr := t.q.Exec(ctx, "ROLLBACK TO SAVEPOINT "+name); rerr != nil {
			return rerr
		}
		if _, rerr := t.q.Exec(ctx, "RELEASE SAVEPOINT "+name); rerr != nil {
			return rerr
		}
		return err
	}
	_, err := t.q.Exec(ctx, "RELEASE SAVEPOINT "+name)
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

func (t *sqlTx) Kernel() store.KernelTx { return kernelTx{t} }

// --- helpers --------------------------------------------------------------

// isPGCode reports whether err is a Postgres error with the given
// SQLSTATE.
func isPGCode(err error, code string) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == code
}

// isSerialization reports retryable transaction failures.
func isSerialization(err error) bool {
	return isPGCode(err, "40001") || isPGCode(err, "40P01")
}

// isUnique reports whether err is a unique violation on constraint
// ("" matches any unique violation).
func isUnique(err error, constraint string) bool {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "23505" {
		return false
	}
	return constraint == "" || pe.ConstraintName == constraint
}

func mapErr(err error, notFoundWhat string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) && notFoundWhat != "" {
		return schema.Errorf(schema.CodeNotFound, "%s not found", notFoundWhat)
	}
	return err
}

func notFound(what string) error {
	return schema.Errorf(schema.CodeNotFound, "%s not found", what)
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

// junmarshal decodes a stored JSON column; "" is the zero value. A
// column that does not decode is corruption and is returned, never
// silently zeroed.
func junmarshal(s string, v any) error {
	if s == "" {
		return nil
	}
	if err := json.Unmarshal([]byte(s), v); err != nil {
		return fmt.Errorf("stored %T does not decode: %w", v, err)
	}
	return nil
}

// dollars renders "$start,...,$start+n-1" for IN lists.
func dollars(start, n int) string {
	s := ""
	for i := 0; i < n; i++ {
		if i > 0 {
			s += ","
		}
		s += fmt.Sprintf("$%d", start+i)
	}
	return s
}

func inArgs(ss []string) []any {
	a := make([]any, len(ss))
	for i, s := range ss {
		a[i] = s
	}
	return a
}

// --- graph ------------------------------------------------------------------

type graphTx struct{ *sqlTx }

func (t graphTx) PutCheckpoint(ctx context.Context, rec *store.GraphCheckpointRecord, expected int64) error {
	frontier, _ := json.Marshal(rec.Frontier)
	state, _ := json.Marshal(rec.State)
	visits, _ := json.Marshal(rec.Visits)
	if expected == 0 {
		_, err := t.q.Exec(ctx,
			`INSERT INTO graph_checkpoints
			 (scope, run_id, frontier_json, state_json, visits_json, version, updated_at)
			 VALUES ($1,$2,$3,$4,$5,1,$6)`,
			rec.Scope, rec.RunID, frontier, state, visits, rec.UpdatedAt)
		return err
	}
	tag, err := t.q.Exec(ctx,
		`UPDATE graph_checkpoints
		 SET frontier_json=$1, state_json=$2, visits_json=$3, version=$4, updated_at=$5
		 WHERE scope=$6 AND run_id=$7 AND version=$8`,
		frontier, state, visits, expected+1, rec.UpdatedAt,
		rec.Scope, rec.RunID, expected)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return schema.Errorf(schema.CodeStateConflict,
			"graph checkpoint conflict for run %s", rec.RunID)
	}
	return nil
}

func (t graphTx) GetCheckpoint(ctx context.Context, scope, runID string) (store.GraphCheckpointRecord, error) {
	var r store.GraphCheckpointRecord
	var frontier, state, visits []byte
	err := t.q.QueryRow(ctx,
		`SELECT frontier_json, state_json, visits_json, version, updated_at
		 FROM graph_checkpoints WHERE scope=$1 AND run_id=$2`, scope, runID).
		Scan(&frontier, &state, &visits, &r.Checkpoint, &r.UpdatedAt)
	if err != nil {
		return r, mapErr(err, "graph checkpoint")
	}
	r.Scope, r.RunID = scope, runID
	if err := errors.Join(json.Unmarshal(frontier, &r.Frontier),
		json.Unmarshal(state, &r.State), json.Unmarshal(visits, &r.Visits)); err != nil {
		return r, fmt.Errorf("graph checkpoint %s/%s: %w", scope, runID, err)
	}
	return r, nil
}

func (t graphTx) InsertStep(ctx context.Context, rec *store.GraphStepRecord) error {
	var seq int64
	if err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM graph_steps
		 WHERE scope=$1 AND run_id=$2`, rec.Scope, rec.RunID).Scan(&seq); err != nil {
		return err
	}
	rec.Seq = seq
	_, err := t.q.Exec(ctx,
		`INSERT INTO graph_steps
		 (scope, run_id, step_key, node, iteration, branch, seq, status, call_id,
		  child_run_id, input_json, output_json, error, started_at, finished_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		rec.Scope, rec.RunID, rec.StepKey, rec.Node, rec.Iteration, rec.Branch,
		rec.Seq, rec.Status, rec.CallID, rec.ChildRunID,
		jstrOrNil(rec.Input), jstrOrNil(rec.Output), rec.Error,
		rec.StartedAt, rec.FinishedAt)
	return err
}

func (t graphTx) UpdateStep(ctx context.Context, rec *store.GraphStepRecord) error {
	tag, err := t.q.Exec(ctx,
		`UPDATE graph_steps SET status=$1, call_id=$2, child_run_id=$3, output_json=$4,
		 error=$5, finished_at=$6, state_json=$10
		 WHERE scope=$7 AND run_id=$8 AND step_key=$9`,
		rec.Status, rec.CallID, rec.ChildRunID, jstrOrNil(rec.Output),
		rec.Error, rec.FinishedAt,
		rec.Scope, rec.RunID, rec.StepKey, jstrOrNil(rec.State))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return notFound("graph step " + rec.StepKey)
	}
	return nil
}

func (t graphTx) GetStep(ctx context.Context, scope, runID, stepKey string) (store.GraphStepRecord, error) {
	var r store.GraphStepRecord
	var input, output, state *[]byte
	err := t.q.QueryRow(ctx,
		`SELECT node, iteration, branch, seq, status, call_id, child_run_id,
		 input_json, output_json, error, started_at, finished_at, state_json
		 FROM graph_steps WHERE scope=$1 AND run_id=$2 AND step_key=$3`,
		scope, runID, stepKey).
		Scan(&r.Node, &r.Iteration, &r.Branch, &r.Seq, &r.Status, &r.CallID,
			&r.ChildRunID, &input, &output, &r.Error, &r.StartedAt, &r.FinishedAt, &state)
	if err != nil {
		return r, mapErr(err, "graph step")
	}
	r.Scope, r.RunID, r.StepKey = scope, runID, stepKey
	r.Input, r.Output, r.State = ptrJSON(input), ptrJSON(output), ptrJSON(state)
	return r, nil
}

func (t graphTx) ListSteps(ctx context.Context, scope, runID string) ([]store.GraphStepRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT step_key, node, iteration, branch, seq, status, call_id,
		 child_run_id, input_json, output_json, error, started_at, finished_at, state_json
		 FROM graph_steps WHERE scope=$1 AND run_id=$2 ORDER BY seq`,
		scope, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.GraphStepRecord
	for rows.Next() {
		var r store.GraphStepRecord
		var input, output, state *[]byte
		if err := rows.Scan(&r.StepKey, &r.Node, &r.Iteration, &r.Branch,
			&r.Seq, &r.Status, &r.CallID, &r.ChildRunID, &input, &output,
			&r.Error, &r.StartedAt, &r.FinishedAt, &state); err != nil {
			return nil, err
		}
		r.Scope, r.RunID = scope, runID
		r.Input, r.Output, r.State = ptrJSON(input), ptrJSON(output), ptrJSON(state)
		out = append(out, r)
	}
	return out, rows.Err()
}

func jstrOrNil(v json.RawMessage) any {
	if len(v) == 0 {
		return nil
	}
	return string(v)
}

func ptrJSON(s *[]byte) json.RawMessage {
	if s == nil {
		return nil
	}
	return json.RawMessage(*s)
}
