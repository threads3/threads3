package postgres

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/sqlkv"
	"github.com/threads3/threads3/store"
)

// kernelTx implements store.KernelTx (tables: store/sqlkv.DDL).
type kernelTx struct{ *sqlTx }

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
			sqlkv.ExpiresMs(r.ExpiresAt), r.TTL.Milliseconds(), emb)
		return err
	}
	_, err := t.q.Exec(ctx,
		`INSERT INTO kernel_store (scope, namespace, item_key, value, index_text, vector, created_ms, updated_ms, expires_ms, ttl_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		 ON CONFLICT (scope, namespace, item_key) DO UPDATE SET value=EXCLUDED.value, index_text=EXCLUDED.index_text, vector=EXCLUDED.vector, updated_ms=EXCLUDED.updated_ms, expires_ms=EXCLUDED.expires_ms, ttl_ms=EXCLUDED.ttl_ms`,
		r.Scope, r.Namespace, r.Key, string(r.Value), r.IndexText, string(r.Vector), r.CreatedAt.UnixMilli(), r.UpdatedAt.UnixMilli(),
		sqlkv.ExpiresMs(r.ExpiresAt), r.TTL.Milliseconds())
	return err
}

const kvCols = sqlkv.KVCols

func (t kernelTx) KVGet(ctx context.Context, scope, namespace, key string) (store.KVRecord, error) {
	r := store.KVRecord{Scope: scope}
	err := sqlkv.ScanKV(t.q.QueryRow(ctx, `SELECT `+kvCols+` FROM kernel_store WHERE scope=$1 AND namespace=$2 AND item_key=$3`,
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
		sqlkv.ExpiresMs(expires), scope, namespace, key)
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
	q, args := sqlkv.KVListSQL(scope, prefix, lq, func(n int) string { return "$" + strconv.Itoa(n) }, sqlkv.Postgres, t.vec)
	rows, err := t.q.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.KVRecord
	for rows.Next() {
		r := store.KVRecord{Scope: scope}
		if err := sqlkv.ScanKV(rows.Scan, &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
