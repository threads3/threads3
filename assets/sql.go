package assets

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// SQLDialect selects the DDL and placeholder syntax of a database driver.
type SQLDialect int

const (
	SQLSQLite SQLDialect = iota
	SQLMySQL
	SQLPostgres
)

// SQLStore is a Store over database/sql. The schema is independent of the
// high-level runtime store and works with SQLite, MySQL and PostgreSQL
// drivers; drivers live in their own integration modules.
type SQLStore struct {
	db     *sql.DB
	dollar bool
}

var _ LabelStore = (*SQLStore)(nil)

// NewSQLStore creates the schema if needed and returns a SQL store.
func NewSQLStore(ctx context.Context, db *sql.DB, dialect SQLDialect) (*SQLStore, error) {
	if db == nil {
		return nil, fmt.Errorf("%w nil SQL database", ErrInvalid)
	}
	if dialect != SQLSQLite && dialect != SQLMySQL && dialect != SQLPostgres {
		return nil, fmt.Errorf("%w SQL dialect %d", ErrInvalid, dialect)
	}
	s := &SQLStore{db: db, dollar: dialect == SQLPostgres}
	text, blob := "TEXT", "BLOB"
	metadataText := "TEXT"
	if dialect == SQLMySQL {
		text, blob = "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", "LONGBLOB"
		metadataText = "LONGTEXT"
	}
	if dialect == SQLPostgres {
		blob = "BYTEA"
	}
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS threads3_asset_meta (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			schema_version INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS threads3_assets (
			kind ` + text + ` NOT NULL,
			name ` + text + ` NOT NULL,
			version BIGINT NOT NULL,
			digest VARCHAR(64) NOT NULL,
			media_type TEXT NOT NULL,
			metadata_json ` + metadataText + ` NOT NULL,
			data ` + blob + ` NOT NULL,
			message TEXT NOT NULL,
			created_at TEXT NOT NULL,
			PRIMARY KEY (kind, name, version)
		)`,
		`CREATE TABLE IF NOT EXISTS threads3_asset_labels (
			kind ` + text + ` NOT NULL,
			name ` + text + ` NOT NULL,
			label ` + text + ` NOT NULL,
			version BIGINT NOT NULL,
			updated_at TEXT NOT NULL,
			PRIMARY KEY (kind, name, label)
		)`,
	}
	for _, q := range stmts {
		if _, err := db.ExecContext(ctx, q); err != nil {
			return nil, err
		}
	}
	seed := `INSERT INTO threads3_asset_meta (id, schema_version) VALUES (1, 1) ON CONFLICT DO NOTHING`
	if dialect == SQLMySQL {
		seed = `INSERT IGNORE INTO threads3_asset_meta (id, schema_version) VALUES (1, 1)`
	}
	if _, err := db.ExecContext(ctx, seed); err != nil {
		return nil, err
	}
	var version int
	if err := db.QueryRowContext(ctx, `SELECT schema_version FROM threads3_asset_meta WHERE id = 1`).Scan(&version); err != nil {
		return nil, err
	}
	if version != 1 {
		return nil, fmt.Errorf("assets: SQL schema version %d is incompatible with version 1", version)
	}
	return s, nil
}

func (s *SQLStore) bind(q string) string {
	if !s.dollar {
		return q
	}
	var b strings.Builder
	n := 1
	for _, r := range q {
		if r == '?' {
			fmt.Fprintf(&b, "$%d", n)
			n++
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// Get implements Store.
func (s *SQLStore) Get(ctx context.Context, ref Ref) (Asset, error) {
	if err := ValidateRef(ref); err != nil {
		return Asset{}, err
	}
	where := "kind = ? AND name = ?"
	args := []any{ref.Kind, ref.Name}
	if exactVersion(ref) {
		version, err := parseSQLVersion(ref.Version)
		if err != nil {
			return Asset{}, err
		}
		where += " AND version = ?"
		args = append(args, version)
	} else if ref.Digest != "" {
		where += " AND digest = ?"
		args = append(args, ref.Digest)
	}
	q := `SELECT version, digest, media_type, metadata_json, data, created_at
		FROM threads3_assets WHERE ` + where + ` ORDER BY version DESC LIMIT 1`
	a, err := s.scanAsset(s.db.QueryRowContext(ctx, s.bind(q), args...), ref.Kind, ref.Name)
	if errors.Is(err, sql.ErrNoRows) {
		return Asset{}, fmt.Errorf("%w: %s/%s@%s", ErrNotFound, ref.Kind, ref.Name, ref.Version)
	}
	if err != nil {
		return Asset{}, err
	}
	if err := digestMismatch(ref, a.Digest); err != nil {
		return Asset{}, err
	}
	return a, nil
}

func parseSQLVersion(s string) (int64, error) {
	version, err := strconv.ParseInt(s, 10, 64)
	if err != nil || version <= 0 || fmt.Sprint(version) != s {
		return 0, fmt.Errorf("%w SQL version %q", ErrInvalid, s)
	}
	return version, nil
}

type row interface{ Scan(...any) error }

func (s *SQLStore) scanAsset(r row, kind, name string) (Asset, error) {
	var a Asset
	var version int64
	var md string
	var created string
	if err := r.Scan(&version, &a.Digest, &a.MediaType, &md, &a.Data, &created); err != nil {
		return Asset{}, err
	}
	if md != "" && md != "null" {
		if err := json.Unmarshal([]byte(md), &a.Metadata); err != nil {
			return Asset{}, err
		}
	}
	if got := Digest(a.Data); got != a.Digest {
		return Asset{}, fmt.Errorf("assets: SQL content digest mismatch for %s/%s version %d", kind, name, version)
	}
	a.Kind, a.Name = kind, name
	a.Version = fmt.Sprint(version)
	if _, err := parseSQLVersion(a.Version); err != nil {
		return Asset{}, err
	}
	ts, err := time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return Asset{}, fmt.Errorf("assets: invalid SQL created_at: %w", err)
	}
	a.CreatedAt = ts
	return copyAsset(a), nil
}

// Put implements Store. Versions are monotonically increasing decimal
// integers per kind/name. Re-putting the latest content returns it.
func (s *SQLStore) Put(ctx context.Context, a Asset, msg string) (Ref, error) {
	if err := validateAsset(a); err != nil {
		return Ref{}, err
	}
	if err := validateMessage(msg); err != nil {
		return Ref{}, err
	}
	md, err := json.Marshal(a.Metadata)
	if err != nil {
		return Ref{}, err
	}
	data := a.Data
	if data == nil {
		data = []byte{}
	}
	digest := Digest(data)
	var lastErr error
	for attempt := range sqlWriteAttempts {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return Ref{}, err
		}
		row := tx.QueryRowContext(ctx, s.bind(`SELECT version, digest, media_type, metadata_json, data, created_at
			FROM threads3_assets WHERE kind = ? AND name = ? ORDER BY version DESC LIMIT 1`), a.Kind, a.Name)
		latest, scanErr := s.scanAsset(row, a.Kind, a.Name)
		if scanErr != nil && !errors.Is(scanErr, sql.ErrNoRows) {
			tx.Rollback()
			return Ref{}, scanErr
		}
		if scanErr == nil && latest.Digest == digest && latest.MediaType == a.MediaType && metadataEqual(latest.Metadata, a.Metadata) {
			if err := tx.Commit(); err != nil {
				return Ref{}, err
			}
			return latest.Ref(), nil
		}
		version := int64(1)
		if scanErr == nil {
			n, err := parseSQLVersion(latest.Version)
			if err != nil {
				tx.Rollback()
				return Ref{}, err
			}
			if n == math.MaxInt64 {
				tx.Rollback()
				return Ref{}, errors.New("assets: SQL version overflow")
			}
			version = n + 1
		}
		now := time.Now().UTC().Format(time.RFC3339Nano)
		_, err = tx.ExecContext(ctx, s.bind(`INSERT INTO threads3_assets
			(kind, name, version, digest, media_type, metadata_json, data, message, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			a.Kind, a.Name, version, digest, a.MediaType, string(md), data, msg, now)
		if err == nil {
			if err = tx.Commit(); err == nil {
				return Ref{Kind: a.Kind, Name: a.Name, Version: fmt.Sprint(version), Digest: digest}, nil
			}
		}
		tx.Rollback()
		if !sqlRetryable(err) {
			return Ref{}, err
		}
		lastErr = err
		if attempt == sqlWriteAttempts-1 {
			break
		}
		if err := sqlRetryWait(ctx, attempt); err != nil {
			return Ref{}, err
		}
	}
	return Ref{}, fmt.Errorf("assets: concurrent SQL version allocation: %w", lastErr)
}

const sqlWriteAttempts = 32

func sqlRetryWait(ctx context.Context, attempt int) error {
	base := time.Duration(1<<min(attempt, 6)) * time.Millisecond
	delay := base/2 + time.Duration(rand.Int64N(int64(base)+1))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

func sqlRetryable(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	for _, needle := range []string{"unique", "duplicate", "constraint failed", "busy", "locked", "deadlock", "could not serialize", "serialization failure"} {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

// History implements Store, newest first.
func (s *SQLStore) History(ctx context.Context, kind, name string) ([]Version, error) {
	if err := ValidateKind(kind); err != nil {
		return nil, err
	}
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, s.bind(`SELECT version, digest, message, created_at
		FROM threads3_assets WHERE kind = ? AND name = ? ORDER BY version DESC`), kind, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Version
	for rows.Next() {
		var v int64
		var digest, msg, created string
		if err := rows.Scan(&v, &digest, &msg, &created); err != nil {
			return nil, err
		}
		ts, err := time.Parse(time.RFC3339Nano, created)
		if err != nil {
			return nil, fmt.Errorf("assets: invalid SQL created_at: %w", err)
		}
		version := fmt.Sprint(v)
		if _, err := parseSQLVersion(version); err != nil {
			return nil, err
		}
		out = append(out, Version{Ref: Ref{Kind: kind, Name: name, Version: version, Digest: digest}, Message: msg, CreatedAt: ts})
	}
	return out, rows.Err()
}

// Label implements Store.
func (s *SQLStore) Label(ctx context.Context, ref Ref, label string) error {
	if err := ValidateLabel(label); err != nil {
		return err
	}
	if !exactVersion(ref) {
		return fmt.Errorf("%w label target version", ErrInvalid)
	}
	a, err := s.Get(ctx, ref)
	if err != nil {
		return err
	}
	version, err := parseSQLVersion(a.Version)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var lastErr error
	for attempt := range sqlWriteAttempts {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.bind(`DELETE FROM threads3_asset_labels WHERE kind = ? AND name = ? AND label = ?`), ref.Kind, ref.Name, label); err != nil {
			tx.Rollback()
			return err
		}
		_, execErr := tx.ExecContext(ctx, s.bind(`INSERT INTO threads3_asset_labels (kind, name, label, version, updated_at) VALUES (?, ?, ?, ?, ?)`), ref.Kind, ref.Name, label, version, now)
		if execErr == nil {
			if err := tx.Commit(); err == nil {
				return nil
			} else {
				execErr = err
			}
		}
		tx.Rollback()
		if !sqlRetryable(execErr) {
			return execErr
		}
		lastErr = execErr
		if attempt == sqlWriteAttempts-1 {
			break
		}
		if err := sqlRetryWait(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("assets: concurrent SQL label update: %w", lastErr)
}

// ResolveLabel implements LabelStore.
func (s *SQLStore) ResolveLabel(ctx context.Context, kind, name, label string) (Ref, error) {
	if err := ValidateKind(kind); err != nil {
		return Ref{}, err
	}
	if err := ValidateName(name); err != nil {
		return Ref{}, err
	}
	if err := ValidateLabel(label); err != nil {
		return Ref{}, err
	}
	var version int64
	err := s.db.QueryRowContext(ctx, s.bind(`SELECT version FROM threads3_asset_labels WHERE kind = ? AND name = ? AND label = ?`), kind, name, label).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return Ref{}, fmt.Errorf("%w: label %s on %s/%s", ErrNotFound, label, kind, name)
	}
	if err != nil {
		return Ref{}, err
	}
	a, err := s.Get(ctx, Ref{Kind: kind, Name: name, Version: fmt.Sprint(version)})
	if err != nil {
		return Ref{}, err
	}
	return a.Ref(), nil
}
