package serve

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// SQLQueueDDL returns the queue table for a dialect. NewSQLQueue runs it at
// construction; hosts provisioning schema themselves may run it ahead.
func SQLQueueDDL(d log.SQLDialect) []string {
	key, data, opts := "TEXT", "TEXT", ""
	index := ""
	if d == log.MySQL {
		key, data, opts = "VARCHAR(191)", "LONGTEXT", " ENGINE=InnoDB"
		index = ",\n    KEY serve_queue_ready (scope, lease_until_ms, enqueued_ms, id)"
	}
	ddl := `CREATE TABLE IF NOT EXISTS serve_queue (
    scope ` + key + ` NOT NULL,
    id ` + key + ` NOT NULL,
    agent ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    input ` + data + ` NOT NULL,
    enqueued_ms BIGINT NOT NULL,
    owner ` + key + ` NOT NULL DEFAULT '',
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    attempts BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (scope, id)` + index + `
)` + opts
	if d == log.MySQL {
		return []string{ddl}
	}
	return []string{ddl, `CREATE INDEX IF NOT EXISTS serve_queue_ready ON serve_queue (scope, lease_until_ms, enqueued_ms, id)`}
}

const (
	defaultSQLQueueLeaseTTL = 30 * time.Second
	defaultSQLQueuePoll     = 50 * time.Millisecond
)

// SQLQueueOption configures SQLQueue.
type SQLQueueOption func(*SQLQueue)

// WithSQLQueueLeaseTTL sets the lease lifetime (default 30s).
func WithSQLQueueLeaseTTL(ttl time.Duration) SQLQueueOption {
	return func(q *SQLQueue) {
		if ttl > 0 {
			q.ttl = ttl
		}
	}
}

// WithSQLQueuePollInterval sets the empty-queue poll interval (default 50ms).
func WithSQLQueuePollInterval(interval time.Duration) SQLQueueOption {
	return func(q *SQLQueue) {
		if interval > 0 {
			q.poll = interval
		}
	}
}

// SQLQueue is a durable queue stored in SQL, ordered by database enqueue time. A lease expires unless
// renewed; a worker crash therefore makes the task visible to another worker.
type SQLQueue struct {
	db     *sql.DB
	d      log.SQLDialect
	scope  string
	ttl    time.Duration
	poll   time.Duration
	pg     bool
	once   sync.Once
	closed chan struct{}
}

// NewSQLQueue constructs a queue over db. The caller retains ownership of db.
func NewSQLQueue(db *sql.DB, d log.SQLDialect, scope string, opts ...SQLQueueOption) (*SQLQueue, error) {
	q := &SQLQueue{db: db, d: d, scope: scope, ttl: defaultSQLQueueLeaseTTL, poll: defaultSQLQueuePoll, pg: d == log.Postgres, closed: make(chan struct{})}
	for _, opt := range opts {
		opt(q)
	}
	for _, ddl := range SQLQueueDDL(d) {
		if _, err := db.Exec(ddl); err != nil {
			return nil, err
		}
	}
	return q, nil
}

func (q *SQLQueue) nowExpr() string {
	switch q.d {
	case log.Postgres:
		return `CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)`
	case log.MySQL:
		return `CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)`
	default:
		return `CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)`
	}
}

func (q *SQLQueue) expiryExpr() string {
	ms := q.ttl.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	return fmt.Sprintf("(%s+%d)", q.nowExpr(), ms)
}

func (q *SQLQueue) query(query string) string {
	if !q.pg {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

type sqlInput struct {
	Messages []schema.Message `json:"messages"`
	Entries  []log.Entry      `json:"entries,omitempty"`
}

// Enqueue durably adds t.
func (q *SQLQueue) Enqueue(ctx context.Context, t Task) error {
	select {
	case <-q.closed:
		return ErrQueueClosed
	default:
	}
	raw, err := json.Marshal(sqlInput{Messages: t.Input.Messages, Entries: t.Input.Entries})
	if err != nil {
		return err
	}
	_, err = q.db.ExecContext(ctx, q.query(`INSERT INTO serve_queue (scope,id,agent,thread_id,input,enqueued_ms) VALUES (?,?,?,?,?,`+q.nowExpr()+`)`),
		q.scope, t.ID, t.Agent, t.Thread, string(raw))
	return err
}

// Dequeue leases the next available task, polling while the queue is empty.
func (q *SQLQueue) Dequeue(ctx context.Context) (Lease, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.closed:
			return nil, ErrQueueClosed
		default:
		}
		lease, ok, err := q.tryDequeue(ctx)
		if err == nil && ok {
			return lease, nil
		}
		if err != nil && errors.Is(err, context.Canceled) {
			return nil, err
		}
		timer := time.NewTimer(q.poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-q.closed:
			timer.Stop()
			return nil, ErrQueueClosed
		case <-timer.C:
		}
	}
}

func (q *SQLQueue) tryDequeue(ctx context.Context) (*sqlLease, bool, error) {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	var t Task
	var raw string
	var leaseUntil int64
	suffix := ""
	if q.d != log.SQLite {
		suffix = " FOR UPDATE SKIP LOCKED"
	}
	err = tx.QueryRowContext(ctx, q.query(`SELECT id,agent,thread_id,input,lease_until_ms FROM serve_queue WHERE scope=? AND lease_until_ms<`+q.nowExpr()+` ORDER BY enqueued_ms,id LIMIT 1`+suffix), q.scope).
		Scan(&t.ID, &t.Agent, &t.Thread, &raw, &leaseUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	leaseOwner := id.New("worker")
	res, err := tx.ExecContext(ctx, q.query(`UPDATE serve_queue SET owner=?, lease_until_ms=`+q.expiryExpr()+`, attempts=attempts+1 WHERE scope=? AND id=? AND lease_until_ms=?`),
		leaseOwner, q.scope, t.ID, leaseUntil)
	if err != nil {
		return nil, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	if n == 0 {
		return nil, false, nil
	}
	var in sqlInput
	if err := json.Unmarshal([]byte(raw), &in); err != nil {
		return nil, false, err
	}
	t.Input.Messages = in.Messages
	t.Input.Entries = in.Entries
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return &sqlLease{q: q, task: t, owner: leaseOwner}, true, nil
}

// CancelTask removes a queued or leased task, making cancellation durable:
// a crashed worker cannot cause the task to be retried. It is idempotent.
func (q *SQLQueue) CancelTask(ctx context.Context, id string) error {
	_, err := q.db.ExecContext(ctx, q.query(`DELETE FROM serve_queue WHERE scope=? AND id=?`), q.scope, id)
	return err
}

// Close stops Dequeue callers. It does not close the underlying database.
func (q *SQLQueue) Close() error {
	q.once.Do(func() { close(q.closed) })
	return nil
}

type sqlLease struct {
	q     *SQLQueue
	task  Task
	owner string
}

func (l *sqlLease) Task() Task { return l.task }

func (l *sqlLease) Renew(ctx context.Context) error {
	res, err := l.q.db.ExecContext(ctx, l.q.query(`UPDATE serve_queue SET lease_until_ms=`+l.q.expiryExpr()+` WHERE scope=? AND id=? AND owner=?`), l.q.scope, l.task.ID, l.owner)
	if err != nil {
		return err
	}
	return leaseRowsAffected(res)
}

func (l *sqlLease) RenewInterval() time.Duration { return l.q.ttl / 3 }

func (l *sqlLease) Done(ctx context.Context) error {
	res, err := l.q.db.ExecContext(ctx, l.q.query(`DELETE FROM serve_queue WHERE scope=? AND id=? AND owner=?`), l.q.scope, l.task.ID, l.owner)
	if err != nil {
		return err
	}
	return leaseRowsAffected(res)
}

// ErrQueueLeaseLost reports a renewal or acknowledgement after another owner took the task.
var ErrQueueLeaseLost = errors.New("serve: queue lease lost")

func leaseRowsAffected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrQueueLeaseLost
	}
	return nil
}

var _ CancelingQueue = (*SQLQueue)(nil)
var _ Lease = (*sqlLease)(nil)
