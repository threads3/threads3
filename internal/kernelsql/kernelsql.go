// Package kernelsql implements store.KernelTx over database/sql for the
// stores using "?" placeholders (SQLite, MySQL).
package kernelsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// Querier is the statement surface of a transaction.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// DDL returns the kernel tables for a dialect: key is the type of key
// columns, text of JSON bodies, opts the table options.
func DDL(key, text, opts string) []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS kernel_checkpoints (
    scope ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    seq BIGINT NOT NULL,
    id ` + key + ` NOT NULL,
    body ` + text + ` NOT NULL,
    PRIMARY KEY (scope, thread_id, seq),
    UNIQUE (scope, thread_id, id)
)` + opts,
		`CREATE TABLE IF NOT EXISTS kernel_records (
    scope ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    checkpoint_id ` + key + ` NOT NULL,
    task_id ` + key + ` NOT NULL,
    seq BIGINT NOT NULL,
    kind VARCHAR(32) NOT NULL,
    data ` + text + ` NOT NULL,
    PRIMARY KEY (scope, thread_id, checkpoint_id, task_id, seq)
)` + opts,
	}
}

// LeaseDDL returns the kernel thread-lease table (a later migration).
func LeaseDDL(key, opts string) []string {
	return []string{`CREATE TABLE IF NOT EXISTS kernel_leases (
    scope ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    owner ` + key + ` NOT NULL,
    expires_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, thread_id)
)` + opts}
}

// KVDDL returns the long-term store table (a later migration).
func KVDDL(key, text, opts string) []string {
	return []string{`CREATE TABLE IF NOT EXISTS kernel_store (
    scope ` + key + ` NOT NULL,
    namespace ` + key + ` NOT NULL,
    item_key ` + key + ` NOT NULL,
    value ` + text + ` NOT NULL,
    index_text ` + text + ` NOT NULL,
    vector ` + text + ` NOT NULL,
    created_ms BIGINT NOT NULL,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, namespace, item_key)
)` + opts}
}

// KVTTLDDL adds the long-term store's expiry columns (schema v2).
func KVTTLDDL() []string {
	return []string{
		`ALTER TABLE kernel_store ADD COLUMN expires_ms BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE kernel_store ADD COLUMN ttl_ms BIGINT NOT NULL DEFAULT 0`,
		`CREATE INDEX kernel_store_expiry ON kernel_store (scope, expires_ms)`,
	}
}

// Tx is store.KernelTx over a Querier; MySQL selects that dialect's
// insert-or-ignore and upsert forms (else SQLite's).
type Tx struct {
	Q     Querier
	MySQL bool
}

var _ store.KernelTx = Tx{}

func (t Tx) PutCheckpoint(ctx context.Context, rec *store.KernelCheckpointRecord) error {
	if err := t.Q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM kernel_checkpoints WHERE scope=? AND thread_id=?`,
		rec.Scope, rec.ThreadID).Scan(&rec.Seq); err != nil {
		return err
	}
	_, err := t.Q.ExecContext(ctx,
		`INSERT INTO kernel_checkpoints (scope, thread_id, seq, id, body) VALUES (?,?,?,?,?)`,
		rec.Scope, rec.ThreadID, rec.Seq, rec.ID, string(rec.Body))
	return err
}

func (t Tx) GetCheckpoint(ctx context.Context, scope, threadID, id string) (store.KernelCheckpointRecord, error) {
	r := store.KernelCheckpointRecord{Scope: scope, ThreadID: threadID}
	var row *sql.Row
	if id == "" {
		row = t.Q.QueryRowContext(ctx,
			`SELECT id, seq, body FROM kernel_checkpoints WHERE scope=? AND thread_id=? ORDER BY seq DESC LIMIT 1`, scope, threadID)
	} else {
		row = t.Q.QueryRowContext(ctx,
			`SELECT id, seq, body FROM kernel_checkpoints WHERE scope=? AND thread_id=? AND id=?`, scope, threadID, id)
	}
	var body string
	if err := row.Scan(&r.ID, &r.Seq, &body); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return r, schema.Errorf(schema.CodeNotFound, "kernel checkpoint not found")
		}
		return r, err
	}
	r.Body = json.RawMessage(body)
	return r, nil
}

func (t Tx) ListCheckpoints(ctx context.Context, scope, threadID string, limit int) ([]store.KernelCheckpointRecord, error) {
	if limit <= 0 {
		limit = 1 << 30
	}
	rows, err := t.Q.QueryContext(ctx,
		`SELECT id, seq, body FROM kernel_checkpoints WHERE scope=? AND thread_id=? ORDER BY seq DESC LIMIT ?`, scope, threadID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.KernelCheckpointRecord
	for rows.Next() {
		r := store.KernelCheckpointRecord{Scope: scope, ThreadID: threadID}
		var body string
		if err := rows.Scan(&r.ID, &r.Seq, &body); err != nil {
			return nil, err
		}
		r.Body = json.RawMessage(body)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (t Tx) PutRecord(ctx context.Context, scope, threadID, checkpointID string, r store.KernelRecord) error {
	var seq int64
	if err := t.Q.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM kernel_records WHERE scope=? AND thread_id=? AND checkpoint_id=? AND task_id=?`,
		scope, threadID, checkpointID, r.TaskID).Scan(&seq); err != nil {
		return err
	}
	data := string(r.Data)
	if data == "" {
		data = "null"
	}
	_, err := t.Q.ExecContext(ctx,
		`INSERT INTO kernel_records (scope, thread_id, checkpoint_id, task_id, seq, kind, data) VALUES (?,?,?,?,?,?,?)`,
		scope, threadID, checkpointID, r.TaskID, seq, r.Kind, data)
	return err
}

func (t Tx) Records(ctx context.Context, scope, threadID, checkpointID string) ([]store.KernelRecord, error) {
	rows, err := t.Q.QueryContext(ctx,
		`SELECT task_id, kind, data FROM kernel_records WHERE scope=? AND thread_id=? AND checkpoint_id=? ORDER BY task_id, seq`,
		scope, threadID, checkpointID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.KernelRecord
	for rows.Next() {
		var r store.KernelRecord
		var data string
		if err := rows.Scan(&r.TaskID, &r.Kind, &data); err != nil {
			return nil, err
		}
		r.Data = json.RawMessage(data)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ThreadRecords implements store.KernelThreadRecords.
func (t Tx) ThreadRecords(ctx context.Context, scope, threadID string) (map[string][]store.KernelRecord, error) {
	rows, err := t.Q.QueryContext(ctx,
		`SELECT checkpoint_id, task_id, kind, data FROM kernel_records WHERE scope=? AND thread_id=? ORDER BY checkpoint_id, task_id, seq`,
		scope, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]store.KernelRecord{}
	for rows.Next() {
		var r store.KernelRecord
		var cp, data string
		if err := rows.Scan(&cp, &r.TaskID, &r.Kind, &data); err != nil {
			return nil, err
		}
		r.Data = json.RawMessage(data)
		out[cp] = append(out[cp], r)
	}
	return out, rows.Err()
}

func (t Tx) DeleteThread(ctx context.Context, scope, threadID string) error {
	if _, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_records WHERE scope=? AND thread_id=?`, scope, threadID); err != nil {
		return err
	}
	_, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_checkpoints WHERE scope=? AND thread_id=?`, scope, threadID)
	return err
}

func (t Tx) DeleteThreadTree(ctx context.Context, scope, threadID string) error {
	n := len([]rune(threadID)) + 1
	for _, table := range []string{"kernel_records", "kernel_checkpoints", "kernel_leases"} {
		if _, err := t.Q.ExecContext(ctx, `DELETE FROM `+table+` WHERE scope=? AND (thread_id=? OR substr(thread_id, 1, ?)=?)`,
			scope, threadID, n, threadID+"/"); err != nil {
			return err
		}
	}
	return nil
}

func (t Tx) DeleteCheckpoints(ctx context.Context, scope, threadID string, ids []string) error {
	for _, id := range ids {
		if _, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_records WHERE scope=? AND thread_id=? AND checkpoint_id=?`, scope, threadID, id); err != nil {
			return err
		}
		if _, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_checkpoints WHERE scope=? AND thread_id=? AND id=?`, scope, threadID, id); err != nil {
			return err
		}
	}
	return nil
}

func (t Tx) Lease(ctx context.Context, scope, threadID, owner string, now time.Time, ttl time.Duration) (bool, error) {
	if now.IsZero() && t.MySQL {
		ttlMs := ttl.Milliseconds()
		res, err := t.Q.ExecContext(ctx,
			`UPDATE kernel_leases SET owner=?, expires_ms=ROUND(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000)+? WHERE scope=? AND thread_id=? AND (owner=? OR expires_ms<ROUND(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000))`,
			owner, ttlMs, scope, threadID, owner)
		if err != nil {
			return false, err
		}
		if n, err := res.RowsAffected(); err != nil || n > 0 {
			return n > 0, err
		}
		if res, err = t.Q.ExecContext(ctx,
			`INSERT IGNORE INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES (?,?,?,ROUND(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000)+?)`,
			scope, threadID, owner, ttlMs); err != nil {
			return false, err
		}
		n, err := res.RowsAffected()
		return n > 0, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	exp := now.Add(ttl).UnixMilli()
	res, err := t.Q.ExecContext(ctx,
		`UPDATE kernel_leases SET owner=?, expires_ms=? WHERE scope=? AND thread_id=? AND (owner=? OR expires_ms<?)`,
		owner, exp, scope, threadID, owner, now.UnixMilli())
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return n > 0, err
	}
	verb := "INSERT OR IGNORE"
	if t.MySQL {
		verb = "INSERT IGNORE"
	}
	if res, err = t.Q.ExecContext(ctx,
		verb+` INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES (?,?,?,?)`,
		scope, threadID, owner, exp); err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (t Tx) HoldsLease(ctx context.Context, scope, threadID, owner string) (bool, error) {
	var n int
	err := t.Q.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM kernel_leases WHERE scope=? AND thread_id=? AND owner=?`, scope, threadID, owner).Scan(&n)
	return n > 0, err
}

func (t Tx) ReleaseLease(ctx context.Context, scope, threadID, owner string) error {
	_, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_leases WHERE scope=? AND thread_id=? AND owner=?`, scope, threadID, owner)
	return err
}

func (t Tx) KVPut(ctx context.Context, r *store.KVRecord) error {
	q := `INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms) VALUES (?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT (scope, namespace, item_key) DO UPDATE SET value=excluded.value, index_text=excluded.index_text, vector=excluded.vector, updated_ms=excluded.updated_ms, expires_ms=excluded.expires_ms, ttl_ms=excluded.ttl_ms`
	if t.MySQL {
		q = `INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms) VALUES (?,?,?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE value=VALUES(value), index_text=VALUES(index_text), vector=VALUES(vector), updated_ms=VALUES(updated_ms), expires_ms=VALUES(expires_ms), ttl_ms=VALUES(ttl_ms)`
	}
	_, err := t.Q.ExecContext(ctx, q, r.Scope, r.Namespace, r.Key, string(r.Value), r.IndexText, string(r.Vector),
		r.CreatedAt.UnixMilli(), r.UpdatedAt.UnixMilli(), ExpiresMs(r.ExpiresAt), r.TTL.Milliseconds())
	return err
}

// ExpiresMs is the expires_ms column of an expiry (0 = never).
func ExpiresMs(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

// KVCols are the kernel_store columns ScanKV reads.
const KVCols = `namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms`

const kvCols = KVCols

// ScanKV reads one kernel_store row (columns KVCols) into r.
func ScanKV(scan func(...any) error, r *store.KVRecord) error {
	var value, vec string
	var created, updated, expires, ttl int64
	if err := scan(&r.Namespace, &r.Key, &value, &r.IndexText, &vec, &created, &updated, &expires, &ttl); err != nil {
		return err
	}
	r.Value, r.Vector = json.RawMessage(value), json.RawMessage(vec)
	r.CreatedAt, r.UpdatedAt = time.UnixMilli(created).UTC(), time.UnixMilli(updated).UTC()
	r.ExpiresAt, r.TTL = time.Time{}, time.Duration(ttl)*time.Millisecond
	if expires > 0 {
		r.ExpiresAt = time.UnixMilli(expires).UTC()
	}
	return nil
}

func (t Tx) KVGet(ctx context.Context, scope, namespace, key string) (store.KVRecord, error) {
	r := store.KVRecord{Scope: scope}
	err := ScanKV(t.Q.QueryRowContext(ctx, `SELECT `+kvCols+` FROM kernel_store WHERE scope=? AND namespace=? AND item_key=?`,
		scope, namespace, key).Scan, &r)
	if errors.Is(err, sql.ErrNoRows) {
		return r, schema.Errorf(schema.CodeNotFound, "kernel store item not found")
	}
	return r, err
}

func (t Tx) KVDelete(ctx context.Context, scope, namespace, key string) error {
	_, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_store WHERE scope=? AND namespace=? AND item_key=?`, scope, namespace, key)
	return err
}

func (t Tx) KVTouch(ctx context.Context, scope, namespace, key string, expires time.Time) error {
	_, err := t.Q.ExecContext(ctx, `UPDATE kernel_store SET expires_ms=? WHERE scope=? AND namespace=? AND item_key=?`,
		ExpiresMs(expires), scope, namespace, key)
	return err
}

func (t Tx) KVSweep(ctx context.Context, scope string, now time.Time) (int64, error) {
	res, err := t.Q.ExecContext(ctx, `DELETE FROM kernel_store WHERE scope=? AND expires_ms>0 AND expires_ms<=?`, scope, now.UnixMilli())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (t Tx) KVList(ctx context.Context, scope, prefix string, lq store.KVListQuery) ([]store.KVRecord, error) {
	d := SQLite
	if t.MySQL {
		d = MySQL
	}
	q, args := KVListSQL(scope, prefix, lq, func(int) string { return "?" }, d, false)
	rows, err := t.Q.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.KVRecord
	for rows.Next() {
		r := store.KVRecord{Scope: scope}
		if err := ScanKV(rows.Scan, &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Dialect selects KVListSQL's JSON filter form.
type Dialect int

const (
	SQLite Dialect = iota
	MySQL
	Postgres
)

// KVListSQL builds the KVList query (columns KVCols) for a placeholder
// style (ph(n) = the n-th, 1-based) and dialect; PostgreSQL passes near
// (pgvector available) to order by embedding distance.
func KVListSQL(scope, prefix string, lq store.KVListQuery, ph func(n int) string, d Dialect, near bool) (string, []any) {
	args := []any{scope}
	arg := func(v any) string { args = append(args, v); return ph(len(args)) }
	cols := kvCols
	if lq.NoVectors {
		cols = strings.Replace(cols, "vector", "''", 1)
	}
	q := `SELECT ` + cols + ` FROM kernel_store WHERE scope=` + ph(1)
	if prefix != "" {
		q += ` AND (namespace=` + arg(prefix) + ` OR substr(namespace, 1, ` + arg(len([]rune(prefix))+1) + `)=` + arg(prefix+"/") + `)`
	}
	if len(lq.Words) > 0 {
		var ors []string
		for _, w := range lq.Words {
			esc := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(strings.ToLower(w))
			ors = append(ors, `LOWER(index_text) LIKE `+arg("%"+esc+"%")+` ESCAPE '!'`)
		}
		q += ` AND (` + strings.Join(ors, " OR ") + `)`
	}
	if !lq.AliveAt.IsZero() {
		q += ` AND (expires_ms=0 OR expires_ms>` + arg(lq.AliveAt.UnixMilli()) + `)`
	}
	q += filterSQL(lq.Filter, arg, d)
	switch {
	case near && len(lq.Near) > 0 && lq.Limit > 0:
		v := arg(VectorText(lq.Near))
		q += ` AND embedding IS NOT NULL AND vector_dims(embedding)=` + strconv.Itoa(len(lq.Near)) +
			` ORDER BY embedding <=> ` + v + `::vector LIMIT ` + strconv.Itoa(lq.Limit)
	case len(lq.Near) > 0:
		// no vector search here: every candidate, ranked by the caller
	case lq.Limit > 0:
		q += ` ORDER BY updated_ms DESC LIMIT ` + strconv.Itoa(lq.Limit) + ` OFFSET ` + strconv.Itoa(max(lq.Offset, 0))
	}
	return q, args
}

// filterSQL narrows to items whose top-level fields equal filter's
// values: PostgreSQL and MySQL by JSON containment (exact for scalars, a
// superset for objects and arrays), SQLite by json_extract on scalars
// (other values and keys with quotes are left to the caller).
func filterSQL(filter map[string]json.RawMessage, arg func(any) string, d Dialect) string {
	if len(filter) == 0 {
		return ""
	}
	switch d {
	case Postgres:
		raw, err := json.Marshal(filter)
		if err != nil {
			return ""
		}
		return ` AND value::jsonb @> ` + arg(string(raw)) + `::jsonb`
	case MySQL:
		raw, err := json.Marshal(filter)
		if err != nil {
			return ""
		}
		return ` AND JSON_CONTAINS(value, CAST(` + arg(string(raw)) + ` AS JSON))`
	}
	keys := make([]string, 0, len(filter))
	for k := range filter {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var out strings.Builder
	for _, k := range keys {
		if strings.ContainsAny(k, `"\`) {
			continue
		}
		path := `$."` + k + `"`
		var v any
		if json.Unmarshal(filter[k], &v) != nil {
			continue
		}
		switch x := v.(type) {
		case nil:
			out.WriteString(` AND json_type(value, ` + arg(path) + `)='null'`)
		case bool:
			out.WriteString(` AND json_type(value, ` + arg(path) + `)=` + arg(map[bool]string{true: "true", false: "false"}[x]))
		case string:
			out.WriteString(` AND json_type(value, ` + arg(path) + `)='text' AND json_extract(value, ` + arg(path) + `)=` + arg(x))
		case float64:
			out.WriteString(` AND json_type(value, ` + arg(path) + `) IN ('integer','real') AND json_extract(value, ` + arg(path) + `)=` + arg(x))
		}
	}
	return out.String()
}

// VectorText is a vector in pgvector's text form ("[0.1,0.2]", also JSON).
func VectorText(v []float32) string {
	b := make([]byte, 0, len(v)*8+2)
	b = append(b, '[')
	for i, f := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendFloat(b, float64(f), 'g', -1, 32)
	}
	return string(append(b, ']'))
}
