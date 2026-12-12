package log

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// ErrOwnershipLost reports a write handle whose lease was taken over (or
// could not be renewed for a whole lease TTL): nothing it writes commits
// after the takeover.
var ErrOwnershipLost = errors.New("log: write ownership lost")

// SQLDialect selects the placeholder style and insert-or-ignore verb of
// a SQL store.
type SQLDialect int

const (
	SQLite SQLDialect = iota
	Postgres
	MySQL
)

// SQLDDL returns the session tables (and the shared lease table) for a
// dialect. NewSQL runs them at construction (they are idempotent); hosts
// provisioning schema themselves may run them ahead and use least-
// privilege roles for the store.
func SQLDDL(d SQLDialect) []string {
	key, opts := "TEXT", ""
	data := "TEXT"
	if d == MySQL {
		key, opts = "VARCHAR(191)", " ENGINE=InnoDB"
		// MySQL TEXT caps at 64 KiB but entries carry full message payloads
		// (media blocks before any host-side offload); LONGTEXT matches the
		// engine store's own message columns. PG/SQLite TEXT is unbounded.
		data = "LONGTEXT"
	}
	return []string{
		`CREATE TABLE IF NOT EXISTS kernel_sessions (
    scope ` + key + ` NOT NULL,
    id ` + key + ` NOT NULL,
    version BIGINT NOT NULL,
    created_ns BIGINT NOT NULL,
    updated_ns BIGINT NOT NULL,
    parent ` + key + ` NOT NULL DEFAULT '',
    forked_at ` + key + ` NOT NULL DEFAULT '',
    meta TEXT NOT NULL,
    PRIMARY KEY (scope, id)
)` + opts,
		`CREATE TABLE IF NOT EXISTS kernel_session_entries (
    scope ` + key + ` NOT NULL,
    session_id ` + key + ` NOT NULL,
    seq BIGINT NOT NULL,
    id ` + key + ` NOT NULL,
    parent ` + key + ` NOT NULL,
    prev_hash ` + key + ` NOT NULL DEFAULT '',
    type VARCHAR(64) NOT NULL,
    time_ns BIGINT NOT NULL,
    data ` + data + ` NOT NULL,
    PRIMARY KEY (scope, session_id, seq),
    UNIQUE (scope, session_id, id)
)` + opts,
		`CREATE TABLE IF NOT EXISTS kernel_leases (
    scope ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    owner ` + key + ` NOT NULL,
    expires_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, thread_id)
)` + opts,
	}
}

// SQLStore is a Store over database/sql (SQLite, PostgreSQL, MySQL):
// durable across processes, with write ownership enforced by a lease row
// per session, so a session has at most one writer across every process
// sharing the database. Leases expire after SQLLeaseTTL (a crashed holder
// stops blocking the session) and are renewed while the handle is open;
// hosts sharing a database need clock skew << the TTL. Every append is
// one committed transaction re-checked against the lease, so a stalled
// holder never commits after a takeover.
type SQLStore struct {
	db    *sql.DB
	pg    bool
	mysql bool
	scope string
	ttl   time.Duration
	aead  cipher.AEAD // optional at-rest encryption of entry data
}

// SQLLeaseTTL is how long a session write lease lives without renewal.
const SQLLeaseTTL = 30 * time.Second

// SQLOption configures NewSQL.
type SQLOption func(*SQLStore)

// WithSQLLeaseTTL sets the lease lifetime (default SQLLeaseTTL); tests
// shorten it to exercise takeovers.
func WithSQLLeaseTTL(d time.Duration) SQLOption { return func(s *SQLStore) { s.ttl = d } }

// WithSQLKey encrypts entry data at rest (AES-256-GCM, 32-byte key):
// validation and branching stay in the clear layer, encryption happens
// at the persistence boundary — types, ids, parents and seqs remain
// plaintext (the log's structure is not secret), entry payloads are.
// Entries written without a key read back as they are, so a key can be
// introduced on an existing store (old entries stay plaintext; there is
// no lazy re-encryption).
func WithSQLKey(key []byte) SQLOption {
	return func(s *SQLStore) {
		block, err := aes.NewCipher(key)
		if err != nil {
			panic(fmt.Errorf("log: sql key: %w", err))
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			panic(fmt.Errorf("log: sql key: %w", err))
		}
		s.aead = aead
	}
}

// sealedData is the JSON string marker of an encrypted entry payload.
const sealedData = `"enc1:`

// seal encrypts data into a JSON string carrying the base64 of
// nonce+ciphertext; without a key data passes through.
func (s *SQLStore) seal(data json.RawMessage) (json.RawMessage, error) {
	if s.aead == nil {
		return data, nil
	}
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	ct := s.aead.Seal(nonce, nonce, data, nil)
	out := make([]byte, 0, len(sealedData)+base64.StdEncoding.EncodedLen(len(ct))+2)
	out = append(out, sealedData...)
	out = base64.StdEncoding.AppendEncode(out, ct)
	out = append(out, '"')
	return out, nil
}

// open reverses seal; data without the marker is plaintext (written
// before the key was introduced).
func (s *SQLStore) open(data json.RawMessage) (json.RawMessage, error) {
	if s.aead == nil || !bytes.HasPrefix(data, []byte(sealedData)) {
		return data, nil
	}
	raw, err := base64.StdEncoding.DecodeString(string(bytes.Trim(data[len(sealedData):], `"`)))
	if err != nil {
		return nil, fmt.Errorf("log: encrypted entry: %w", err)
	}
	if len(raw) < s.aead.NonceSize() {
		return nil, errors.New("log: encrypted entry too short")
	}
	out, err := s.aead.Open(nil, raw[:s.aead.NonceSize()], raw[s.aead.NonceSize():], nil)
	if err != nil {
		return nil, fmt.Errorf("log: encrypted entry: %w", err)
	}
	return out, nil
}

// NewSQL returns a Store on db partitioned by scope ("" is fine for
// single-tenant use), creating its tables when missing. The db stays the
// caller's (Close of handles never closes it); for SQLite configure a
// single writer connection and busy_timeout yourself.
//
// Schema creation and the audit-column probe use context.Background because
// this compatibility signature predates cancellable startup. Network hosts
// with a startup deadline should call NewSQLContext instead; otherwise a
// schema lock or stalled driver connection can block construction even after
// the surrounding service open timeout expires.
func NewSQL(db *sql.DB, d SQLDialect, scope string, opts ...SQLOption) (Store, error) {
	return NewSQLContext(context.Background(), db, d, scope, opts...)
}

// NewSQLContext is NewSQL with caller-controlled cancellation for its
// idempotent schema initialization. The context is used only during
// construction; Store methods receive their own per-call contexts later. This
// distinction matters for network SQL: a deadline must cover CREATE TABLE,
// catalog probes and compatibility ALTERs without making the returned store
// unusable after that startup deadline expires.
func NewSQLContext(ctx context.Context, db *sql.DB, d SQLDialect, scope string, opts ...SQLOption) (Store, error) {
	s := &SQLStore{db: db, pg: d == Postgres, mysql: d == MySQL, scope: scope, ttl: SQLLeaseTTL}
	for _, o := range opts {
		o(s)
	}
	for _, ddl := range SQLDDL(d) {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return nil, fmt.Errorf("log: sql schema: %w", err)
		}
	}
	if err := s.ensureAuditSchema(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func sqliteHasColumn(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull int
		var dflt any
		var pk int
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, rows.Err()
		}
	}
	return false, rows.Err()
}

// ensureAuditSchema adds prev_hash for deployments created before audit
// chaining. It checks the catalog first because duplicate-column errors are
// driver-specific; a concurrent migration can still race and is accepted
// when the database reports the column as already present.
func (s *SQLStore) ensureAuditSchema(ctx context.Context) error {
	exists := false
	switch {
	case s.pg:
		var n int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='kernel_session_entries' AND column_name='prev_hash'`).Scan(&n); err != nil {
			return fmt.Errorf("log: sql audit schema probe: %w", err)
		}
		exists = n != 0
	case s.mysql:
		var n int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='kernel_session_entries' AND column_name='prev_hash'`).Scan(&n); err != nil {
			return fmt.Errorf("log: sql audit schema probe: %w", err)
		}
		exists = n != 0
	default:
		var err error
		exists, err = sqliteHasColumn(ctx, s.db, "kernel_session_entries", "prev_hash")
		if err != nil {
			return fmt.Errorf("log: sql audit schema probe: %w", err)
		}
	}
	if exists {
		return nil
	}
	columnType := "TEXT"
	if s.mysql {
		// MySQL forbids defaults on TEXT columns; the DDL key type fits hashes.
		columnType = "VARCHAR(191)"
	}
	if _, err := s.db.ExecContext(ctx, `ALTER TABLE kernel_session_entries ADD COLUMN prev_hash `+columnType+` NOT NULL DEFAULT ''`); err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "duplicate column") || strings.Contains(lower, "already exists") {
			return nil
		}
		return fmt.Errorf("log: sql audit schema: %w", err)
	}
	return nil
}

// q rewrites ? placeholders for PostgreSQL.
func (s *SQLStore) q(query string) string {
	if !s.pg {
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

// insertIgnore is the dialect's upsert-less insert: rows that already
// exist are silently skipped.
func (s *SQLStore) insertIgnore() string {
	switch {
	case s.pg:
		return `INSERT INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES (?,?,?,?) ON CONFLICT DO NOTHING`
	case s.mysql:
		return `INSERT IGNORE INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES (?,?,?,?)`
	}
	return `INSERT OR IGNORE INTO kernel_leases (scope, thread_id, owner, expires_ms) VALUES (?,?,?,?)`
}

type sqlHandle struct {
	st     *SQLStore
	header Header
	access Access
	owner  string

	mu     sync.Mutex
	lg     *log
	closed bool
	lost   bool

	stop chan struct{}
	done chan struct{}
}

func (s *SQLStore) Create(ctx context.Context, h Header) (Handle, error) {
	h, err := newHeader(h)
	if err != nil {
		return nil, err
	}
	owner := newID() + newID()
	err = s.tx(ctx, func(tx *sql.Tx) error {
		var x string
		err := tx.QueryRowContext(ctx, s.q(`SELECT id FROM kernel_sessions WHERE scope=? AND id=?`), s.scope, h.ID).Scan(&x)
		switch {
		case err == nil:
			return ErrExists
		case !errors.Is(err, sql.ErrNoRows):
			return err
		}
		ok, err := s.lease(ctx, tx, h.ID, owner)
		if err != nil {
			return err
		}
		if !ok {
			return ErrAlreadyOwned
		}
		meta := metaJSON(h.Meta)
		_, err = tx.ExecContext(ctx, s.q(`INSERT INTO kernel_sessions (scope, id, version, created_ns, updated_ns, parent, forked_at, meta) VALUES (?,?,?,?,?,?,?,?)`),
			s.scope, h.ID, h.Version, h.Created.UnixNano(), h.Created.UnixNano(), h.Parent, h.ForkedAt, meta)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s.handle(h, ReadWrite, owner), nil
}

func (s *SQLStore) Open(ctx context.Context, id string, access Access) (Handle, error) {
	var h Header
	var owner string
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var err error
		h, err = s.getHeader(ctx, tx, id)
		if err != nil {
			return err
		}
		if access != ReadWrite {
			return nil
		}
		owner = newID() + newID()
		ok, err := s.lease(ctx, tx, id, owner)
		if err != nil {
			return err
		}
		if !ok {
			return ErrAlreadyOwned
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	wh := s.handle(h, access, owner)
	if err := wh.sync(ctx); err != nil {
		wh.Close()
		return nil, err
	}
	return wh, nil
}

// ReadEntries implements RangeReader with a direct seq-range SELECT. Unlike
// a read-only sqlHandle, it does not retain every observed row in memory for
// the lifetime of the caller's stream. Each append is already its own
// committed transaction in this store, so a SELECT started after that commit
// observes it without waiting for a separate Flush barrier.
func (s *SQLStore) ReadEntries(ctx context.Context, id string, from int64, n int) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if from < 0 {
		from = 0
	}
	out, err := s.selectEntries(ctx, id, from, -1, n)
	if err != nil {
		return nil, err
	}
	if needsHashFill(out) {
		// Rows written before audit chaining have no stored prev_hash. Handles
		// hide that migration detail because they always fold the log forward
		// from sequence zero; a stateless range read cannot infer the missing
		// parent hash from the bounded rows alone. Modern rows take the fast
		// path above. Only when a legacy row is present do we read the needed
		// contiguous prefix and reuse FillHashes, preserving handle-equivalent
		// entries at the cost proportional to that legacy prefix.
		if from == 0 {
			out = FillHashes(out)
		} else {
			// Rows are ordered, so the last requested sequence bounds the prefix
			// needed for hash reconstruction. Use an unlimited prefix read only
			// for the theoretical MaxInt64 edge, where no exclusive upper bound
			// can represent inclusion of that final sequence without overflow.
			end := int64(-1)
			if last := out[len(out)-1].Seq; last < math.MaxInt64 {
				end = last + 1
			}
			all, err := s.selectEntries(ctx, id, 0, end, 0)
			if err != nil {
				return nil, err
			}
			out = rangedFromFilled(FillHashes(all), from, n)
		}
	}
	if len(out) == 0 {
		// Entries alone cannot distinguish an existing empty/end-of-log thread
		// from an absent one. Pay that extra existence lookup only in the idle
		// or empty case; when rows are present, the append-only/delete-in-one-
		// transaction design already proves the thread existed for this read.
		var x string
		err := s.db.QueryRowContext(ctx, s.q(`SELECT id FROM kernel_sessions WHERE scope=? AND id=?`), s.scope, id).Scan(&x)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
	}
	return out, ctx.Err()
}

// selectEntries scans raw stored rows in sequence order. before is exclusive
// when non-negative; n <= 0 means unlimited. It deliberately does not check
// thread existence: ReadEntries layers that public contract on top only when
// an empty result makes existence ambiguous.
func (s *SQLStore) selectEntries(ctx context.Context, id string, from, before int64, n int) ([]Entry, error) {
	query := `SELECT seq, id, parent, prev_hash, type, time_ns, data FROM kernel_session_entries WHERE scope=? AND session_id=? AND seq>=?`
	args := []any{s.scope, id, from}
	if before >= 0 {
		query += ` AND seq<?`
		args = append(args, before)
	}
	query += ` ORDER BY seq`
	if n > 0 {
		// All supported dialects accept a bound LIMIT. Keeping the clause
		// out of the unlimited form avoids depending on dialect-specific
		// sentinel values such as SQLite's negative limit.
		query += ` LIMIT ?`
		args = append(args, n)
	}
	rows, err := s.db.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Entry
	for rows.Next() {
		var e Entry
		var ns int64
		var data string
		if err := rows.Scan(&e.Seq, &e.ID, &e.Parent, &e.PrevHash, &e.Type, &ns, &data); err != nil {
			return nil, err
		}
		e.Time = time.Unix(0, ns).UTC()
		if e.Data, err = s.open(json.RawMessage(data)); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// needsHashFill reports whether a range contains legacy rows whose audit link
// was not stored. The root is excluded because it has no parent hash to fill.
func needsHashFill(entries []Entry) bool {
	for _, e := range entries {
		if e.Parent != "" && e.PrevHash == "" {
			return true
		}
	}
	return false
}

// rangedFromFilled selects the originally requested rows after a legacy hash
// prefix has been reconstructed. Filtering by sequence rather than slicing by
// position keeps the helper honest even if a corrupted database has gaps.
func rangedFromFilled(filled []Entry, from int64, n int) []Entry {
	var out []Entry
	for _, e := range filled {
		if e.Seq >= from {
			out = append(out, e)
		}
	}
	if n > 0 && len(out) > n {
		out = out[:n]
	}
	return out
}

func (s *SQLStore) handle(h Header, access Access, owner string) *sqlHandle {
	wh := &sqlHandle{st: s, header: h, access: access, owner: owner, lg: newLog(), stop: make(chan struct{}), done: make(chan struct{})}
	if access == ReadWrite {
		go wh.renew()
	} else {
		close(wh.done)
	}
	return wh
}

func (s *SQLStore) getHeader(ctx context.Context, tx *sql.Tx, id string) (Header, error) {
	var h Header
	var version, created, updated int64
	var meta string
	err := tx.QueryRowContext(ctx, s.q(`SELECT id, version, created_ns, parent, forked_at, meta FROM kernel_sessions WHERE scope=? AND id=?`),
		s.scope, id).Scan(&h.ID, &version, &created, &h.Parent, &h.ForkedAt, &meta)
	if errors.Is(err, sql.ErrNoRows) {
		return h, ErrNotFound
	}
	if err != nil {
		return h, err
	}
	h.Version, h.Created = int(version), time.Unix(0, created).UTC()
	_ = updated
	if meta != "" {
		_ = json.Unmarshal([]byte(meta), &h.Meta)
	}
	return h, nil
}

func (s *SQLStore) Stat(ctx context.Context, id string) (Info, error) {
	var info Info
	err := s.tx(ctx, func(tx *sql.Tx) error {
		h, err := s.getHeader(ctx, tx, id)
		if err != nil {
			return err
		}
		var updated int64
		if err := tx.QueryRowContext(ctx, s.q(`SELECT updated_ns FROM kernel_sessions WHERE scope=? AND id=?`),
			s.scope, id).Scan(&updated); err != nil {
			return err
		}
		cnt := int64(0)
		if err := tx.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM kernel_session_entries WHERE scope=? AND session_id=?`),
			s.scope, id).Scan(&cnt); err != nil {
			return err
		}
		info = Info{Header: h, Entries: cnt, Updated: time.Unix(0, updated).UTC()}
		return nil
	})
	return info, err
}

func (s *SQLStore) List(ctx context.Context) ([]Info, error) {
	var out []Info
	err := s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, s.q(`SELECT id, version, created_ns, updated_ns, parent, forked_at, meta,
			(SELECT COUNT(*) FROM kernel_session_entries e WHERE e.scope=kernel_sessions.scope AND e.session_id=kernel_sessions.id)
			FROM kernel_sessions WHERE scope=? ORDER BY updated_ns DESC, id`), s.scope)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var info Info
			var version, created, updated int64
			var meta string
			if err := rows.Scan(&info.Header.ID, &version, &created, &updated, &info.Header.Parent, &info.Header.ForkedAt, &meta, &info.Entries); err != nil {
				return err
			}
			info.Header.Version, info.Header.Created = int(version), time.Unix(0, created).UTC()
			info.Updated = time.Unix(0, updated).UTC()
			if meta != "" {
				_ = json.Unmarshal([]byte(meta), &info.Header.Meta)
			}
			out = append(out, info)
		}
		return rows.Err()
	})
	return out, err
}

func (s *SQLStore) Delete(ctx context.Context, id string) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		var exp int64
		err := tx.QueryRowContext(ctx, s.q(`SELECT expires_ms FROM kernel_leases WHERE scope=? AND thread_id=?`), s.scope, id).Scan(&exp)
		if err == nil && exp > time.Now().UnixMilli() {
			return ErrAlreadyOwned
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		for _, q := range []string{
			`DELETE FROM kernel_session_entries WHERE scope=? AND session_id=?`,
			`DELETE FROM kernel_sessions WHERE scope=? AND id=?`,
			`DELETE FROM kernel_leases WHERE scope=? AND thread_id=?`,
		} {
			if _, err := tx.ExecContext(ctx, s.q(q), s.scope, id); err != nil {
				return err
			}
		}
		return nil
	})
}

// tx runs fn in one transaction.
func (s *SQLStore) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// execer is the Exec surface of a transaction or the pool.
type execer interface {
	ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error)
}

// lease takes or renews the session's lease for owner (caller clock).
func (s *SQLStore) lease(ctx context.Context, tx execer, id, owner string) (bool, error) {
	exp := time.Now().Add(s.ttl).UnixMilli()
	res, err := tx.ExecContext(ctx, s.q(`UPDATE kernel_leases SET owner=?, expires_ms=? WHERE scope=? AND thread_id=? AND (owner=? OR expires_ms<?)`),
		owner, exp, s.scope, id, owner, time.Now().UnixMilli())
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return n > 0, err
	}
	res, err = tx.ExecContext(ctx, s.q(s.insertIgnore()),
		s.scope, id, owner, exp)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// holdsLease reports whether owner still holds the session's lease.
func (s *SQLStore) holdsLease(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, id, owner string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM kernel_leases WHERE scope=? AND thread_id=? AND owner=?`),
		s.scope, id, owner).Scan(&n)
	return n > 0, err
}

func metaJSON(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	raw, _ := json.Marshal(m)
	return string(raw)
}

// renew refreshes the lease until Close or ownership loss.
func (h *sqlHandle) renew() {
	defer close(h.done)
	tick := time.NewTicker(h.st.ttl / 3)
	defer tick.Stop()
	lastOK := time.Now()
	for {
		select {
		case <-h.stop:
			return
		case <-tick.C:
		}
		ok, err := h.st.lease(context.Background(), txShim{h.st.db}, h.header.ID, h.owner)
		h.mu.Lock()
		switch {
		case err == nil && ok:
			lastOK = time.Now()
		case err == nil && !ok:
			h.lost = true // another owner holds it
		case time.Since(lastOK) >= h.st.ttl:
			h.lost = true // unrenewable for a whole TTL
		}
		lost := h.lost
		h.mu.Unlock()
		if lost {
			return
		}
	}
}

// txShim runs lease statements outside an explicit transaction (renewal).
type txShim struct{ db *sql.DB }

func (t txShim) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return t.db.ExecContext(ctx, q, args...)
}

func (h *sqlHandle) Header() Header { return cloneHeader(h.header) }
func (h *sqlHandle) Access() Access { return h.access }

func (h *sqlHandle) usable() error {
	if h.closed {
		return ErrClosed
	}
	return nil
}

// writable gates operations that change the log: once the lease is lost
// they never succeed again.
func (h *sqlHandle) writable() error {
	if err := h.usable(); err != nil {
		return err
	}
	if h.lost {
		return ErrOwnershipLost
	}
	return nil
}

func (h *sqlHandle) Len() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return int64(len(h.lg.entries))
}

// sync adds entries appended since the handle last looked.
func (h *sqlHandle) sync(ctx context.Context) error {
	rows, err := h.st.db.QueryContext(ctx, h.st.q(`SELECT seq, id, parent, prev_hash, type, time_ns, data FROM kernel_session_entries WHERE scope=? AND session_id=? AND seq>=? ORDER BY seq`),
		h.st.scope, h.header.ID, len(h.lg.entries))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e Entry
		var ns int64
		var data string
		if err := rows.Scan(&e.Seq, &e.ID, &e.Parent, &e.PrevHash, &e.Type, &ns, &data); err != nil {
			return err
		}
		e.Time = time.Unix(0, ns).UTC()
		if e.Data, err = h.st.open(json.RawMessage(data)); err != nil {
			rows.Close()
			return err
		}
		h.lg.add(e)
	}
	return rows.Err()
}

func (h *sqlHandle) Read(ctx context.Context, from int64, n int) ([]Entry, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.usable(); err != nil {
		return nil, err
	}
	if err := h.sync(ctx); err != nil {
		return nil, err
	}
	return h.lg.read(from, n), nil
}

func (h *sqlHandle) Leaf() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lg.leaf
}

func (h *sqlHandle) SetLeaf(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.usable(); err != nil {
		return err
	}
	if err := h.sync(context.Background()); err != nil {
		return err
	}
	return h.lg.setLeaf(id)
}

func (h *sqlHandle) Append(ctx context.Context, es ...Entry) ([]Entry, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.writable(); err != nil {
		return nil, err
	}
	if h.access != ReadWrite {
		return nil, ErrReadOnly
	}
	if err := h.sync(ctx); err != nil {
		return nil, err
	}
	out, err := h.lg.prepare(es, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	err = h.st.tx(ctx, func(tx *sql.Tx) error {
		held, err := h.st.holdsLease(ctx, tx, h.header.ID, h.owner)
		if err != nil {
			return err
		}
		if !held {
			return ErrOwnershipLost
		}
		var maxSeq int64
		if err := tx.QueryRowContext(ctx, h.st.q(`SELECT COALESCE(MAX(seq),-1) FROM kernel_session_entries WHERE scope=? AND session_id=?`),
			h.st.scope, h.header.ID).Scan(&maxSeq); err != nil {
			return err
		}
		if maxSeq != int64(len(h.lg.entries))-1 {
			return fmt.Errorf("%w: stored entries beyond this handle's view", ErrCorrupt)
		}
		for _, e := range out {
			data, derr := h.st.seal(e.Data)
			if derr != nil {
				return derr
			}
			if _, err := tx.ExecContext(ctx, h.st.q(`INSERT INTO kernel_session_entries (scope, session_id, seq, id, parent, prev_hash, type, time_ns, data) VALUES (?,?,?,?,?,?,?,?,?)`),
				h.st.scope, h.header.ID, e.Seq, e.ID, e.Parent, e.PrevHash, e.Type, e.Time.UnixNano(), string(data)); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, h.st.q(`UPDATE kernel_sessions SET updated_ns=? WHERE scope=? AND id=?`),
			time.Now().UTC().UnixNano(), h.st.scope, h.header.ID)
		return err
	})
	if err != nil {
		if errors.Is(err, ErrOwnershipLost) {
			h.lost = true
		}
		return nil, err
	}
	h.lg.commit(out)
	return append([]Entry(nil), out...), nil
}

func (h *sqlHandle) Flush(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.writable(); err != nil {
		return err
	}
	if h.access != ReadWrite {
		return ctx.Err()
	}
	// every append is a committed transaction; the barrier verifies the
	// handle still owns the session
	held, err := h.st.holdsLease(ctx, h.st.db, h.header.ID, h.owner)
	if err != nil {
		return err
	}
	if !held {
		h.lost = true
		return ErrOwnershipLost
	}
	return ctx.Err()
}

func (h *sqlHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()
	if h.access == ReadWrite {
		close(h.stop)
		<-h.done
		_, _ = h.st.db.Exec(h.st.q(`DELETE FROM kernel_leases WHERE scope=? AND thread_id=? AND owner=?`),
			h.st.scope, h.header.ID, h.owner)
	}
	return nil
}
