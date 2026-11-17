// Package sqlite is a SQLite-backed checkpoint.Saver (modernc.org/sqlite,
// no cgo): durable threads in a single file.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"github.com/threads3/framework/kernel/checkpoint"
)

// Saver stores checkpoints in one SQLite database.
type Saver struct{ db *sql.DB }

var (
	_ checkpoint.Saver         = (*Saver)(nil)
	_ checkpoint.StepCommitter = (*Saver)(nil)
)

// execer is the database or a transaction.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS kernel_checkpoints (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	thread_id TEXT NOT NULL,
	id TEXT NOT NULL,
	body TEXT NOT NULL,
	UNIQUE (thread_id, id)
);
CREATE INDEX IF NOT EXISTS kernel_checkpoints_thread ON kernel_checkpoints (thread_id, seq);
CREATE TABLE IF NOT EXISTS kernel_records (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	thread_id TEXT NOT NULL,
	checkpoint_id TEXT NOT NULL,
	task_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS kernel_records_cp ON kernel_records (thread_id, checkpoint_id, seq);
`

// Open opens (creating if needed) the database at path.
func Open(path string) (*Saver, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("checkpoint sqlite: schema: %w", err)
	}
	return &Saver{db: db}, nil
}

// Close closes the database.
func (s *Saver) Close() error { return s.db.Close() }

func (s *Saver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	body, err := encode(cp)
	if err != nil {
		return err
	}
	return putCheckpoint(ctx, s.db, cp, body)
}

func encode(cp checkpoint.Checkpoint) ([]byte, error) {
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	return json.Marshal(cp)
}

func putCheckpoint(ctx context.Context, db execer, cp checkpoint.Checkpoint, body []byte) error {
	_, err := db.ExecContext(ctx, `INSERT INTO kernel_checkpoints (thread_id, id, body) VALUES (?, ?, ?)`, cp.ThreadID, cp.ID, string(body))
	return err
}

func putRecord(ctx context.Context, db execer, threadID, checkpointID string, r checkpoint.Record) error {
	data := string(r.Data)
	if data == "" {
		data = "null"
	}
	_, err := db.ExecContext(ctx, `INSERT INTO kernel_records (thread_id, checkpoint_id, task_id, kind, data) VALUES (?, ?, ?, ?, ?)`,
		threadID, checkpointID, r.TaskID, r.Kind, data)
	return err
}

// PutSteps implements checkpoint.StepCommitter: the steps' records and
// checkpoints in one transaction (one commit per step instead of two).
// The saver has no transaction type for OnCommit hooks: a step with hooks
// fails the commit.
func (s *Saver) PutSteps(ctx context.Context, steps []checkpoint.StepWrite) error {
	bodies := make([][]byte, len(steps))
	for i, st := range steps {
		if len(st.Hooks) > 0 {
			return errors.New("checkpoint sqlite: OnCommit hooks need a checkpointer with transactions")
		}
		if st.Next != nil {
			b, err := encode(*st.Next)
			if err != nil {
				return err
			}
			bodies[i] = b
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, st := range steps {
		if st.Record != nil {
			if err := putRecord(ctx, tx, st.ThreadID, st.CheckpointID, *st.Record); err != nil {
				return err
			}
		}
		if st.Next != nil {
			if err := putCheckpoint(ctx, tx, *st.Next, bodies[i]); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *Saver) Get(ctx context.Context, threadID, id string) (*checkpoint.Checkpoint, error) {
	var row *sql.Row
	if id == "" {
		row = s.db.QueryRowContext(ctx, `SELECT body FROM kernel_checkpoints WHERE thread_id = ? ORDER BY seq DESC LIMIT 1`, threadID)
	} else {
		row = s.db.QueryRowContext(ctx, `SELECT body FROM kernel_checkpoints WHERE thread_id = ? AND id = ?`, threadID, id)
	}
	var body string
	if err := row.Scan(&body); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, checkpoint.ErrNotFound
		}
		return nil, err
	}
	var cp checkpoint.Checkpoint
	if err := json.Unmarshal([]byte(body), &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func (s *Saver) List(ctx context.Context, threadID string, limit int) ([]checkpoint.Checkpoint, error) {
	if limit <= 0 {
		limit = -1
	}
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM kernel_checkpoints WHERE thread_id = ? ORDER BY seq DESC LIMIT ?`, threadID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []checkpoint.Checkpoint
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		var cp checkpoint.Checkpoint
		if err := json.Unmarshal([]byte(body), &cp); err != nil {
			return nil, err
		}
		out = append(out, cp)
	}
	return out, rows.Err()
}

// Threads implements checkpoint.ThreadLister: most recently written first.
func (s *Saver) Threads(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		limit = -1
	}
	rows, err := s.db.QueryContext(ctx, `SELECT thread_id FROM kernel_checkpoints GROUP BY thread_id ORDER BY MAX(seq) DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Saver) PutRecord(ctx context.Context, threadID, checkpointID string, r checkpoint.Record) error {
	return putRecord(ctx, s.db, threadID, checkpointID, r)
}

func (s *Saver) Records(ctx context.Context, threadID, checkpointID string) ([]checkpoint.Record, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT task_id, kind, data FROM kernel_records WHERE thread_id = ? AND checkpoint_id = ? ORDER BY seq`, threadID, checkpointID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []checkpoint.Record
	for rows.Next() {
		var r checkpoint.Record
		var data string
		if err := rows.Scan(&r.TaskID, &r.Kind, &data); err != nil {
			return nil, err
		}
		r.Data = json.RawMessage(data)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ThreadRecords implements checkpoint.ThreadRecorder.
func (s *Saver) ThreadRecords(ctx context.Context, threadID string) (map[string][]checkpoint.Record, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT checkpoint_id, task_id, kind, data FROM kernel_records WHERE thread_id = ? ORDER BY seq`, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]checkpoint.Record{}
	for rows.Next() {
		var r checkpoint.Record
		var cp, data string
		if err := rows.Scan(&cp, &r.TaskID, &r.Kind, &data); err != nil {
			return nil, err
		}
		r.Data = json.RawMessage(data)
		out[cp] = append(out[cp], r)
	}
	return out, rows.Err()
}

// DeleteCheckpoints implements checkpoint.Pruner.
func (s *Saver) DeleteCheckpoints(ctx context.Context, threadID string, ids []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `DELETE FROM kernel_records WHERE thread_id = ? AND checkpoint_id = ?`, threadID, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM kernel_checkpoints WHERE thread_id = ? AND id = ?`, threadID, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Saver) DeleteThread(ctx context.Context, threadID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM kernel_records WHERE thread_id = ?`, threadID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM kernel_checkpoints WHERE thread_id = ?`, threadID); err != nil {
		return err
	}
	return tx.Commit()
}
