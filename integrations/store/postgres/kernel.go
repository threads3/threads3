package postgres

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/integrations/store/postgres/internal/kernelsql"
	"github.com/threads3/threads3/store"
)

// kernelTx implements store.KernelTx (tables: internal/kernelsql.DDL).
type kernelTx struct{ *sqlTx }

func (t kernelTx) PutCheckpoint(ctx context.Context, rec *store.KernelCheckpointRecord) error {
	if err := t.q.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2`,
		rec.Scope, rec.ThreadID).Scan(&rec.Seq); err != nil {
		return err
	}
	_, err := t.q.Exec(ctx,
		`INSERT INTO kernel_checkpoints (scope, thread_id, seq, id, body) VALUES ($1,$2,$3,$4,$5)`,
		rec.Scope, rec.ThreadID, rec.Seq, rec.ID, string(rec.Body))
	return err
}

func (t kernelTx) GetCheckpoint(ctx context.Context, scope, threadID, id string) (store.KernelCheckpointRecord, error) {
	r := store.KernelCheckpointRecord{Scope: scope, ThreadID: threadID}
	q, args := `SELECT id, seq, body FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2 ORDER BY seq DESC LIMIT 1`, []any{scope, threadID}
	if id != "" {
		q, args = `SELECT id, seq, body FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2 AND id=$3`, append(args, id)
	}
	var body string
	if err := t.q.QueryRow(ctx, q, args...).Scan(&r.ID, &r.Seq, &body); err != nil {
		return r, mapErr(err, "kernel checkpoint")
	}
	r.Body = json.RawMessage(body)
	return r, nil
}

func (t kernelTx) ListCheckpoints(ctx context.Context, scope, threadID string, limit int) ([]store.KernelCheckpointRecord, error) {
	if limit <= 0 {
		limit = 1 << 30
	}
	rows, err := t.q.Query(ctx,
		`SELECT id, seq, body FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2 ORDER BY seq DESC LIMIT $3`, scope, threadID, limit)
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

func (t kernelTx) PutRecord(ctx context.Context, scope, threadID, checkpointID string, r store.KernelRecord) error {
	data := string(r.Data)
	if data == "" {
		data = "null"
	}
	_, err := t.q.Exec(ctx,
		`INSERT INTO kernel_records (scope, thread_id, checkpoint_id, task_id, seq, kind, data)
		 SELECT $1,$2,$3,$4, COALESCE(MAX(seq), 0) + 1, $5, $6 FROM kernel_records
		 WHERE scope=$1 AND thread_id=$2 AND checkpoint_id=$3 AND task_id=$4`,
		scope, threadID, checkpointID, r.TaskID, r.Kind, data)
	return err
}

func (t kernelTx) Records(ctx context.Context, scope, threadID, checkpointID string) ([]store.KernelRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT task_id, kind, data FROM kernel_records WHERE scope=$1 AND thread_id=$2 AND checkpoint_id=$3 ORDER BY task_id, seq`,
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
func (t kernelTx) ThreadRecords(ctx context.Context, scope, threadID string) (map[string][]store.KernelRecord, error) {
	rows, err := t.q.Query(ctx,
		`SELECT checkpoint_id, task_id, kind, data FROM kernel_records WHERE scope=$1 AND thread_id=$2 ORDER BY checkpoint_id, task_id, seq`,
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

func (t kernelTx) DeleteThread(ctx context.Context, scope, threadID string) error {
	if _, err := t.q.Exec(ctx, `DELETE FROM kernel_records WHERE scope=$1 AND thread_id=$2`, scope, threadID); err != nil {
		return err
	}
	_, err := t.q.Exec(ctx, `DELETE FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2`, scope, threadID)
	return err
}

func (t kernelTx) DeleteThreadTree(ctx context.Context, scope, threadID string) error {
	n := len([]rune(threadID)) + 1
	for _, table := range []string{"kernel_records", "kernel_checkpoints", "kernel_leases"} {
		if _, err := t.q.Exec(ctx, `DELETE FROM `+table+` WHERE scope=$1 AND (thread_id=$2 OR substr(thread_id, 1, $3)=$4)`,
			scope, threadID, n, threadID+"/"); err != nil {
			return err
		}
	}
	return nil
}

func (t kernelTx) DeleteCheckpoints(ctx context.Context, scope, threadID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := t.q.Exec(ctx, `DELETE FROM kernel_records WHERE scope=$1 AND thread_id=$2 AND checkpoint_id = ANY($3)`, scope, threadID, ids); err != nil {
		return err
	}
	_, err := t.q.Exec(ctx, `DELETE FROM kernel_checkpoints WHERE scope=$1 AND thread_id=$2 AND id = ANY($3)`, scope, threadID, ids)
	return err
}

func (t kernelTx) Lease(ctx context.Context, scope, threadID, owner string, now time.Time, ttl time.Duration) (bool, error) {
	if now.IsZero() {
		tag, err := t.q.Exec(ctx,
			`INSERT INTO kernel_leases (scope, thread_id, owner, expires_ms)
			 VALUES ($1,$2,$3,(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT + $4)
			 ON CONFLICT (scope, thread_id) DO UPDATE SET owner=EXCLUDED.owner, expires_ms=EXCLUDED.expires_ms
			 WHERE kernel_leases.owner=EXCLUDED.owner OR kernel_leases.expires_ms<(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT`,
			scope, threadID, owner, ttl.Milliseconds())
		if err != nil {
			return false, err
		}
		return tag.RowsAffected() > 0, nil
	}
	tag, err := t.q.Exec(ctx,
		`INSERT INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES ($1,$2,$3,$4)
		 ON CONFLICT (scope, thread_id) DO UPDATE SET owner=EXCLUDED.owner, expires_ms=EXCLUDED.expires_ms
		 WHERE kernel_leases.owner=EXCLUDED.owner OR kernel_leases.expires_ms<$5`,
		scope, threadID, owner, now.Add(ttl).UnixMilli(), now.UnixMilli())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (t kernelTx) HoldsLease(ctx context.Context, scope, threadID, owner string) (bool, error) {
	var n int
	err := t.q.QueryRow(ctx,
		`SELECT COUNT(*) FROM kernel_leases WHERE scope=$1 AND thread_id=$2 AND owner=$3`, scope, threadID, owner).Scan(&n)
	return n > 0, err
}

func (t kernelTx) ReleaseLease(ctx context.Context, scope, threadID, owner string) error {
	_, err := t.q.Exec(ctx, `DELETE FROM kernel_leases WHERE scope=$1 AND thread_id=$2 AND owner=$3`, scope, threadID, owner)
	return err
}

func (t kernelTx) KVPut(ctx context.Context, r *store.KVRecord) error {
	if t.vec {
		var emb any // the JSON vector doubles as pgvector text; anything else = no embedding
		if v := strings.TrimSpace(string(r.Vector)); strings.HasPrefix(v, "[") && v != "[]" {
			emb = v
		}
		_, err := t.q.Exec(ctx,
			`INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms, embedding) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::vector)
			 ON CONFLICT (scope, namespace, item_key) DO UPDATE SET value=EXCLUDED.value, index_text=EXCLUDED.index_text, vector=EXCLUDED.vector, updated_ms=EXCLUDED.updated_ms, expires_ms=EXCLUDED.expires_ms, ttl_ms=EXCLUDED.ttl_ms, embedding=EXCLUDED.embedding`,
			r.Scope, r.Namespace, r.Key, string(r.Value), r.IndexText, string(r.Vector), r.CreatedAt.UnixMilli(), r.UpdatedAt.UnixMilli(),
			kernelsql.ExpiresMs(r.ExpiresAt), r.TTL.Milliseconds(), emb)
		return err
	}
	_, err := t.q.Exec(ctx,
		`INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		 ON CONFLICT (scope, namespace, item_key) DO UPDATE SET value=EXCLUDED.value, index_text=EXCLUDED.index_text, vector=EXCLUDED.vector, updated_ms=EXCLUDED.updated_ms, expires_ms=EXCLUDED.expires_ms, ttl_ms=EXCLUDED.ttl_ms`,
		r.Scope, r.Namespace, r.Key, string(r.Value), r.IndexText, string(r.Vector), r.CreatedAt.UnixMilli(), r.UpdatedAt.UnixMilli(),
		kernelsql.ExpiresMs(r.ExpiresAt), r.TTL.Milliseconds())
	return err
}

const kvCols = kernelsql.KVCols

func (t kernelTx) KVGet(ctx context.Context, scope, namespace, key string) (store.KVRecord, error) {
	r := store.KVRecord{Scope: scope}
	err := kernelsql.ScanKV(t.q.QueryRow(ctx, `SELECT `+kvCols+` FROM kernel_store WHERE scope=$1 AND namespace=$2 AND item_key=$3`,
		scope, namespace, key).Scan, &r)
	if err != nil {
		return r, mapErr(err, "kernel store item")
	}
	return r, nil
}

func (t kernelTx) KVDelete(ctx context.Context, scope, namespace, key string) error {
	_, err := t.q.Exec(ctx, `DELETE FROM kernel_store WHERE scope=$1 AND namespace=$2 AND item_key=$3`, scope, namespace, key)
	return err
}

func (t kernelTx) KVTouch(ctx context.Context, scope, namespace, key string, expires time.Time) error {
	_, err := t.q.Exec(ctx, `UPDATE kernel_store SET expires_ms=$1 WHERE scope=$2 AND namespace=$3 AND item_key=$4`,
		kernelsql.ExpiresMs(expires), scope, namespace, key)
	return err
}

func (t kernelTx) KVSweep(ctx context.Context, scope string, now time.Time) (int64, error) {
	tag, err := t.q.Exec(ctx, `DELETE FROM kernel_store WHERE scope=$1 AND expires_ms>0 AND expires_ms<=$2`, scope, now.UnixMilli())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (t kernelTx) KVList(ctx context.Context, scope, prefix string, lq store.KVListQuery) ([]store.KVRecord, error) {
	q, args := kernelsql.KVListSQL(scope, prefix, lq, func(n int) string { return "$" + strconv.Itoa(n) }, kernelsql.Postgres, t.vec)
	rows, err := t.q.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.KVRecord
	for rows.Next() {
		r := store.KVRecord{Scope: scope}
		if err := kernelsql.ScanKV(rows.Scan, &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
