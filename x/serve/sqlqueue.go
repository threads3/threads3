package serve

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// SQLQueueDDL returns the queue, placement, run and worker-directory tables
// for a dialect. NewSQLQueue runs them at construction; hosts provisioning
// schema themselves may run the same bounded DDL ahead.
func SQLQueueDDL(d log.SQLDialect) []string {
	key, data, opts := "TEXT", "TEXT", ""
	index := ""
	if d == log.MySQL {
		key, data, opts = "VARCHAR(191)", "LONGTEXT", " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"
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
	placements := `CREATE TABLE IF NOT EXISTS serve_queue_placement (
    scope ` + key + ` NOT NULL,
    id ` + key + ` NOT NULL,
    placement ` + key + ` NOT NULL,
    PRIMARY KEY (scope, id)
)` + opts
	runs := `CREATE TABLE IF NOT EXISTS serve_runs (
    scope ` + key + ` NOT NULL,
    id ` + key + ` NOT NULL,
    agent ` + key + ` NOT NULL,
    thread_id ` + key + ` NOT NULL,
    run_status ` + key + ` NOT NULL,
    run_result ` + data + `,
    run_error ` + data + `,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, id)
)` + opts
	workers := `CREATE TABLE IF NOT EXISTS serve_workers (
    scope ` + key + ` NOT NULL,
    worker_id ` + key + ` NOT NULL,
    capabilities ` + data + ` NOT NULL,
    heartbeat_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, worker_id)
)` + opts
	assignmentIndex := ""
	if d == log.MySQL {
		assignmentIndex = ",\n    KEY serve_worker_assignment_placement (scope, placement)"
	}
	assignments := `CREATE TABLE IF NOT EXISTS serve_worker_assignments (
    scope ` + key + ` NOT NULL,
    agent ` + key + ` NOT NULL,
    placement ` + key + ` NOT NULL,
    assignment_state ` + key + ` NOT NULL,
    revision BIGINT NOT NULL,
    created_ms BIGINT NOT NULL,
    updated_ms BIGINT NOT NULL,
    PRIMARY KEY (scope, agent)` + assignmentIndex + `
)` + opts
	if d == log.MySQL {
		return []string{ddl, placements, runs, workers, assignments}
	}
	return []string{ddl, `CREATE INDEX IF NOT EXISTS serve_queue_ready ON serve_queue (scope, lease_until_ms, enqueued_ms, id)`, placements, runs, workers, assignments, `CREATE INDEX IF NOT EXISTS serve_worker_assignment_placement ON serve_worker_assignments (scope, placement)`}
}

const (
	defaultSQLQueueLeaseTTL = 30 * time.Second
	defaultSQLQueuePoll     = 50 * time.Millisecond
	// maxPlacementKeyBytes keeps placement predicates bounded and leaves room
	// for a future indexed representation on every supported dialect. The key
	// is an opaque equality token rather than a path or label grammar.
	maxPlacementKeyBytes = 191
	// maxSQLScopeChars matches the VARCHAR(191) character bound used for scope
	// in MySQL DDL. Scope is separate from placement's byte budget because the
	// database column itself is character-counted; rejecting beyond this bound
	// prevents INSERT IGNORE truncation without tightening valid Unicode names.
	maxSQLScopeChars = 191
	// maxPlacementFilterKeys keeps one dequeue query inside the parameter and
	// parser budgets shared by SQLite, PostgreSQL and MySQL. The limit is part
	// of the API contract because silently retrying a query the database cannot
	// prepare would make even unconstrained work invisible forever.
	maxPlacementFilterKeys = 1024
)

// validatePlacementKey rejects keys too large to compare predictably across
// every supported SQL dialect. Keys must be valid UTF-8 because they round-trip
// through SQL text equality; Go strings may otherwise contain arbitrary invalid
// bytes which drivers and collations do not preserve as one portable character
// sequence. NUL is rejected separately because PostgreSQL TEXT cannot store a
// zero byte even when the surrounding string is valid UTF-8. Beyond those
// encoding rules there is deliberately no label grammar: hosts may choose
// opaque hashes, host names or shared filesystem labels.
func validatePlacementKey(key string) error {
	if !utf8.ValidString(key) {
		return errors.New("serve: placement key must be valid UTF-8")
	}
	if strings.ContainsRune(key, '\x00') {
		return errors.New("serve: placement key must not contain NUL")
	}
	if len(key) > maxPlacementKeyBytes {
		return fmt.Errorf("serve: placement key is %d bytes, maximum %d", len(key), maxPlacementKeyBytes)
	}
	return nil
}

// validateSQLQueueScope applies the same portable SQL-key envelope to the
// queue namespace itself. Empty remains a valid legacy namespace, but an
// overlong or non-UTF-8 scope is not: MySQL key columns are character-bounded, and
// INSERT IGNORE would otherwise be especially dangerous because it can turn
// data truncation into a warning and write the row under a different shorter
// scope than the caller intended.
func validateSQLQueueScope(scope string) error {
	if !utf8.ValidString(scope) {
		return errors.New("serve: SQL queue scope must be valid UTF-8")
	}
	if strings.ContainsRune(scope, '\x00') {
		return errors.New("serve: SQL queue scope must not contain NUL")
	}
	if utf8.RuneCountInString(scope) > maxSQLScopeChars {
		return fmt.Errorf("serve: SQL queue scope is %d characters, maximum %d", utf8.RuneCountInString(scope), maxSQLScopeChars)
	}
	return nil
}

// validateSQLWorkerToken applies the same portable encoding and size envelope
// to worker IDs and agent names as placement keys. Directory rows are SQL
// equality keys rather than display labels, so arbitrary bytes and NUL would
// be just as non-portable here even though the text itself is opaque.
func validateSQLWorkerToken(value, label string) error {
	if value == "" {
		return fmt.Errorf("serve: worker directory %s is required", label)
	}
	if !utf8.ValidString(value) {
		return fmt.Errorf("serve: worker directory %s must be valid UTF-8", label)
	}
	if strings.ContainsRune(value, '\x00') {
		return fmt.Errorf("serve: worker directory %s must not contain NUL", label)
	}
	if len(value) > maxPlacementKeyBytes {
		return fmt.Errorf("serve: worker directory %s is %d bytes, maximum %d", label, len(value), maxPlacementKeyBytes)
	}
	return nil
}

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

// WithSQLQueuePlacements restricts dequeue visibility to tasks whose
// placement key matches one of placements, plus unconstrained tasks with an
// empty placement. A queue constructed without this option preserves the
// historical behavior and may lease every task in its scope. Empty entries in
// placements are redundant because unconstrained work is always included and
// are ignored. Dynamic worker pools can later call SetPlacementFilter when a
// workspace scan or agent registration changes the locally constructible set.
// At most 1024 distinct non-empty keys are accepted so every supported SQL
// dialect can prepare the bounded membership query. Placement filtering is a
// scheduling contract: it prevents a worker from
// repeatedly leasing rows it cannot construct, but it is not a sandbox or
// tenant-isolation mechanism.
func WithSQLQueuePlacements(placements ...string) SQLQueueOption {
	return func(q *SQLQueue) {
		q.placementFilter = true
		q.placements = append(q.placements, placements...)
	}
}

const (
	// maxSQLWorkerAgents bounds one heartbeat's capability list at the same
	// operational-key budget already used for placement filters. A worker with
	// more agents should partition its fleet rather than make every control-plane
	// scan copy an unbounded directory row.
	maxSQLWorkerAgents = maxPlacementFilterKeys
	// maxSQLWorkerAgentMetadataBytes keeps one capability's host-provided
	// annotation small enough that heartbeats cannot become a shadow content
	// store even before the whole-payload cap is checked. Metadata is stored
	// verbatim in a shared SQL row, so implementations must never use it for
	// credentials or other secrets.
	maxSQLWorkerAgentMetadataBytes = 4 * 1024
	// maxSQLWorkerHeartbeatBytes is a hard byte cap for the canonical JSON payload.
	// The count cap alone still allows pathological whitespace-free payloads near
	// half a megabyte; this cap keeps heartbeats small enough to remain operational
	// metadata rather than a second durable content store. Worker-specific rich
	// state belongs in the durable log or host-owned storage, not in this row.
	maxSQLWorkerHeartbeatBytes = 512 * 1024
	// sqlWorkerRetention bounds crash-abandoned directory rows. HeartbeatAt
	// remains the honest freshness signal while a row is retained; after one day
	// it is operational noise rather than useful diagnostics and is pruned by the
	// next successful heartbeat in the same scope.
	sqlWorkerRetention = 24 * time.Hour
)

// SQLWorkerAgent is one constructible agent capability advertised by a queue
// worker. Placement is the exact equality token used at queue admission; empty
// means the agent is eligible for unconstrained legacy work. The framework
// deliberately does not interpret Name as a workspace or tenant label.
//
// Metadata is an optional host-owned JSON object carried verbatim with the
// capability. It exists for small non-secret routing/display facts such as a
// product's canonical thread ID; it is not encrypted, redacted, interpreted,
// or migrated by the framework and therefore must never carry credentials.
// Keeping it opaque preserves the generic queue boundary: x/serve stores
// scheduling evidence, while product control planes own the meaning of the
// fields they choose to publish.
type SQLWorkerAgent struct {
	Name      string          `json:"name"`
	Placement string          `json:"placement,omitempty"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
}

// SQLWorkerHeartbeat is the replaceable capability snapshot one worker process
// publishes. Placements advertises the exact execution-domain keys in the
// worker's dequeue filter, including an empty workspace inventory; it is not a
// wildcard and does not describe historical unfiltered workers. Agents is the
// currently constructible agent set. The snapshot is replaced atomically rather
// than merged so scan removals or process restarts cannot leave stale
// capabilities behind in a live worker's row.
type SQLWorkerHeartbeat struct {
	Placements []string         `json:"placements"`
	Agents     []SQLWorkerAgent `json:"agents"`
}

// SQLWorkerDirectoryEntry is one operational worker heartbeat stored beside a
// SQL queue. It is discovery/scheduling metadata, not durable workflow history:
// a crashed worker can leave a stale row until retention pruning, and consumers
// must judge freshness from HeartbeatAt rather than treating presence as a
// liveness lease or a security boundary.
type SQLWorkerDirectoryEntry struct {
	ID          string
	Placements  []string
	Agents      []SQLWorkerAgent
	HeartbeatAt time.Time
}

const (
	// SQLWorkerAssignmentActive means new input may be admitted for the exact
	// placement recorded in the row. SQLWorkerAssignmentRevoked is a durable
	// tombstone: operator cleanup or decommission must survive control-plane
	// restarts and must not be erased by a later heartbeat rediscovery.
	SQLWorkerAssignmentActive  = "active"
	SQLWorkerAssignmentRevoked = "revoked"
	// SQLWorkerAssignmentMigrating is a durable admission hold used while a
	// host-owned migration moves checkout/artifact state between execution
	// domains. Placement remains the source domain throughout the hold, so
	// already admitted drain retains its routing provenance while new input is
	// rejected until the host either completes or aborts the migration.
	SQLWorkerAssignmentMigrating = "migrating"
)

var (
	// ErrWorkerAssignmentNotFound means no durable assignment exists for the
	// requested agent in this queue scope. Discovery uses this as a first-use
	// signal rather than as proof that the agent was retired.
	ErrWorkerAssignmentNotFound = errors.New("serve: worker assignment not found")
	// ErrWorkerAssignmentConflict means the durable row names a different
	// placement or lifecycle state than the caller expected. Placement is
	// routing authority, so callers must resolve the conflict explicitly rather
	// than overwrite it from merely operational heartbeat evidence.
	ErrWorkerAssignmentConflict = errors.New("serve: worker assignment conflict")
	// ErrWorkerAssignmentRevoked means an operator tombstoned the assignment.
	// Automatic rediscovery must not resurrect it; only an explicit reinstate
	// operation may do so.
	ErrWorkerAssignmentRevoked = errors.New("serve: worker assignment revoked")
	// ErrWorkerAssignmentMigrating means the routing row is intentionally
	// frozen while host-owned migration state is copied. It is an operational
	// conflict, not a retirement tombstone: the host must complete the move to
	// the target or abort back to the source before new input can be admitted.
	ErrWorkerAssignmentMigrating = errors.New("serve: worker assignment migration in progress")
)

// SQLWorkerAssignment is the durable cross-process routing/lifecycle record
// for one remote-capable agent. Unlike a worker heartbeat, this row is not a
// liveness signal and is not pruned: Placement is the authoritative execution
// domain admitted for new work until explicit migration, while State preserves
// operator cleanup/decommission tombstones. A revoked row may have an empty
// placement when cleanup won the race before any discovery admission existed;
// that empty value means no authorized execution domain rather than the legacy
// unconstrained queue placement. Revision increases on every state
// or placement mutation so operators and tests can distinguish a reused row
// from the original admission decision. The framework intentionally stores no
// migration target, workspace checkout or artifact data here: those facts
// belong to host-owned migration tooling, while this row only freezes or
// releases queue routing authority in a state every worker can enforce.
type SQLWorkerAssignment struct {
	Agent     string
	Placement string
	State     string
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// SQLQueue is a durable queue stored in SQL, ordered by database enqueue
// time. A lease expires unless renewed; a worker crash therefore makes the task visible to another worker.
type SQLQueue struct {
	db     *sql.DB
	d      log.SQLDialect
	scope  string
	ttl    time.Duration
	poll   time.Duration
	pg     bool
	once   sync.Once
	closed chan struct{}

	placementFilter bool
	placements      []string

	// placementMu protects the SQL fragment and arguments together. Dequeue
	// must never combine a newly widened key list with the placeholder count of
	// the previous fragment; replacing both under one lock makes the visibility
	// change atomic even while worker scans update the filter concurrently.
	placementMu   sync.RWMutex
	placementSQL  string
	placementArgs []any
}

// NewSQLQueue constructs a queue over db. The caller retains ownership of db.
//
// Schema creation uses context.Background because this compatibility
// signature predates cancellable startup. Network hosts with a startup
// deadline should call NewSQLQueueContext instead; otherwise a schema lock or
// stalled driver connection can outlive the service open timeout that was
// meant to bound startup.
func NewSQLQueue(db *sql.DB, d log.SQLDialect, scope string, opts ...SQLQueueOption) (*SQLQueue, error) {
	return NewSQLQueueContext(context.Background(), db, d, scope, opts...)
}

// NewSQLQueueContext is NewSQLQueue with caller-controlled cancellation for
// idempotent schema initialization. The context is scoped to construction;
// dequeue, enqueue, lease renewal and operational run writes continue to use
// their own call contexts after the startup deadline has expired.
func NewSQLQueueContext(ctx context.Context, db *sql.DB, d log.SQLDialect, scope string, opts ...SQLQueueOption) (*SQLQueue, error) {
	if err := validateSQLQueueScope(scope); err != nil {
		return nil, err
	}
	q := &SQLQueue{db: db, d: d, scope: scope, ttl: defaultSQLQueueLeaseTTL, poll: defaultSQLQueuePoll, pg: d == log.Postgres, closed: make(chan struct{})}
	for _, opt := range opts {
		opt(q)
	}
	// A misconfigured startup key should fail at startup rather than silently
	// making the dequeue predicate match nothing forever. SetPlacementFilter
	// performs the same validation for later dynamic replacements.
	if q.placementFilter {
		if err := q.SetPlacementFilter(q.placements...); err != nil {
			return nil, err
		}
		q.placements = nil
	}
	for _, ddl := range SQLQueueDDL(d) {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// SetPlacementFilter atomically replaces the placement keys this worker may
// dequeue. Calling it with no keys does not restore the historical unfiltered
// shape: because the call is an explicit filter operation, the worker remains
// eligible only for unconstrained rows and cannot accidentally claim foreign
// rows during a scan that temporarily finds no constructible workspaces. At
// most 1024 distinct non-empty keys are accepted; larger configurations fail
// before installation instead of leaving the worker to retry a query its SQL
// dialect cannot prepare. The replacement is purely operational worker state;
// durable rows keep the exact placement copied at admission, and a snapshot is
// either the whole old filter or the whole validated new filter for any one
// dequeue attempt.
func (q *SQLQueue) SetPlacementFilter(placements ...string) error {
	if err := validatePlacementKeySet(placements); err != nil {
		return err
	}
	placementSQL, placementArgs := q.buildPlacementFilter(placements)
	q.placementMu.Lock()
	q.placementSQL = placementSQL
	q.placementArgs = placementArgs
	q.placementMu.Unlock()
	return nil
}

// placementSnapshot returns the immutable SQL fragment and argument slice for
// one dequeue attempt. Writers replace the slice rather than mutating it, so
// after the lock is released the fragment and placeholder count cannot diverge.
func (q *SQLQueue) placementSnapshot() (string, []any) {
	q.placementMu.RLock()
	defer q.placementMu.RUnlock()
	return q.placementSQL, q.placementArgs
}

// buildPlacementFilter removes duplicates and redundant empty entries, then
// renders the dialect-aware dequeue predicate for one atomically installed
// snapshot. Placement rows live in a side table keyed by the queue row's scope
// and id. Missing metadata means unconstrained, which keeps rows written
// before placement existed drainable without ALTERing legacy queue tables.
func (q *SQLQueue) buildPlacementFilter(placements []string) (string, []any) {
	seen := map[string]bool{}
	accepted := make([]string, 0, len(placements))
	for _, placement := range placements {
		if placement == "" || seen[placement] {
			continue
		}
		seen[placement] = true
		accepted = append(accepted, placement)
	}
	membership, args := q.placementMembership(accepted)
	correlation := q.placementCorrelation()
	missing := `NOT EXISTS (SELECT 1 FROM serve_queue_placement p WHERE ` + correlation + `)`
	matching := `EXISTS (SELECT 1 FROM serve_queue_placement p WHERE ` + correlation + ` AND ` + membership + `)`
	return ` AND (` + missing + ` OR ` + matching + `)`, args
}

// placementMembership renders one flat IN predicate rather than a chain of OR
// expressions. SQLite in particular applies its expression-depth limit to a
// thousand-way OR chain even when every comparison is trivial; an IN list is
// one indexed membership operation and supports the documented worker-filter
// size. MySQL still needs its two-phase equality shape: the plain IN list gives
// the optimizer an indexable candidate predicate under a legacy collation,
// while the explicitly converted binary IN list makes the final comparison
// exact and case-sensitive after connection-charset conversion.
func (q *SQLQueue) placementMembership(keys []string) (string, []any) {
	if len(keys) == 0 {
		// An explicitly placement-filtered worker with no keys may still take
		// unconstrained work, but must not fall back to the historical unfiltered
		// shape and claim foreign rows.
		return "1=0", nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
	args := make([]any, 0, len(keys)*2)
	for _, key := range keys {
		args = append(args, key)
	}
	if q.d != log.MySQL {
		return "p.placement IN (" + placeholders + ")", args
	}
	exactColumn := "CONVERT(p.placement USING utf8mb4) COLLATE utf8mb4_0900_bin"
	exactPlaceholders := strings.TrimSuffix(strings.Repeat("CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin,", len(keys)), ",")
	for _, key := range keys {
		args = append(args, key)
	}
	return "(p.placement IN (" + placeholders + ") AND " + exactColumn + " IN (" + exactPlaceholders + "))", args
}

// validatePlacementKeySet validates every key and bounds the number of
// distinct non-empty keys before a filter snapshot can be installed. Empty
// entries do not count because normalization removes them as redundant.
func validatePlacementKeySet(placements []string) error {
	seen := map[string]bool{}
	accepted := 0
	for _, placement := range placements {
		if err := validatePlacementKey(placement); err != nil {
			return err
		}
		if placement == "" || seen[placement] {
			continue
		}
		seen[placement] = true
		accepted++
	}
	if accepted > maxPlacementFilterKeys {
		return fmt.Errorf("serve: placement filter has %d keys, maximum %d", accepted, maxPlacementFilterKeys)
	}
	return nil
}

// placementCorrelation compares the side-table primary key with the outer
// queue row. Identifier equality is part of queue isolation, so legacy MySQL
// collation or charset conversion must not make case-equivalent scopes or ids
// share placement metadata.
func (q *SQLQueue) placementCorrelation() string {
	return q.eqColumns("p.scope", "serve_queue.scope") + " AND " + q.eqColumns("p.id", "serve_queue.id")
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

// eq renders exact equality for one internally controlled identifier column.
// MySQL deployments created before the DDL pinned a binary collation may use
// case-insensitive column collations or non-UTF-8 legacy encodings. The first
// predicate deliberately uses the column's own collation so MySQL can perform
// an indexed range lookup and narrow InnoDB row locks; the second applies an
// explicit utf8mb4 binary collation to the comparison itself. Unlike a BINARY
// cast, that compares the same character values after MySQL's normal charset
// conversion instead of comparing incompatible raw byte encodings. Both sides
// are converted before COLLATE is applied because a client may force another
// connection charset and interpolate parameters into string literals; applying
// a utf8mb4 collation directly to such a literal is rejected by MySQL. Unlike
// a collation-only predicate, the plain prefix still gives the optimizer an
// indexable lookup on legacy ai_ci indexes. eqArgs duplicates each MySQL value
// because the two predicates cannot share one wire placeholder.
func (q *SQLQueue) eq(column string) string {
	if q.d == log.MySQL {
		exactColumn := "CONVERT(" + column + " USING utf8mb4) COLLATE utf8mb4_0900_bin"
		return column + " = ? AND " + exactColumn + " = CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin"
	}
	return column + " = ?"
}

// eqColumns renders exact equality between two identifier columns. Unlike eq,
// no indexed candidate predicate or wire placeholder is needed because both
// sides are database values; on legacy MySQL tables the explicit utf8mb4
// binary comparison is therefore the whole predicate.
func (q *SQLQueue) eqColumns(left, right string) string {
	if q.d == log.MySQL {
		return "CONVERT(" + left + " USING utf8mb4) COLLATE utf8mb4_0900_bin = CONVERT(" + right + " USING utf8mb4) COLLATE utf8mb4_0900_bin"
	}
	return left + " = " + right
}

// eqArgs expands identifier values in the same left-to-right order as the eq
// predicates in a query. PostgreSQL and SQLite need one argument per column;
// MySQL needs the same value for its indexed collation-candidate predicate and
// its exact binary-collation predicate.
func (q *SQLQueue) eqArgs(values ...any) []any {
	out := make([]any, 0, len(values)*2)
	for _, value := range values {
		out = append(out, value)
		if q.d == log.MySQL {
			out = append(out, value)
		}
	}
	return out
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
	Tenant        string `json:"tenant,omitempty"`
	User          string `json:"user,omitempty"`
	QuotaAdmitted bool   `json:"quota_admitted,omitempty"`
	Key           string `json:"key,omitempty"`
	// Messages remains raw until the execution shape is known. Ordinary input
	// rows still contain the historical message array; reconcile rows contain
	// the compatibility sentinel object documented below. Decoding this field
	// before that branch would either discard the mixed-version protection or
	// reject valid queued verdicts in the new worker as well.
	Messages json.RawMessage `json:"messages"`
	Entries  []log.Entry     `json:"entries,omitempty"`
	// ResumeAnswers is deliberately not omitempty: a continuation-only resume
	// is an empty object, while a missing field in older rows means an input
	// invocation. Keeping that distinction avoids turning a queued recovery
	// continuation into a malformed new-input invocation after restart.
	ResumeAnswers map[string]any `json:"resume_answers"`
	// Reconcile is omitted in rows written before queued reconciliation existed;
	// nil therefore unambiguously means the older input/resume task shapes. Its
	// raw verdict JSON does not pass through float64 on decode.
	Reconcile *ReconcileInput `json:"reconcile,omitempty"`
}

// sqlQueuedReconcileMessages intentionally makes the existing messages field
// an object rather than the array understood by workers released before queued
// reconciliation. Adding a new top-level task-kind/version field alone would
// not protect a mixed-version pool because those old decoders ignore unknown
// fields and would then execute the reconcile row as an empty input. Those
// decoders cannot ignore a type error in a field they already understand: they
// fail before leasing/acknowledging the row, leaving it available for a new
// worker instead of silently discarding the operator verdict. New workers
// recognize the sentinel only for rows that also carry reconcile data.
const sqlQueuedReconcileMessages = `{"unsupported_task":"reconcile"}`

func marshalSQLInput(t Task) ([]byte, error) {
	messages, err := json.Marshal(t.Input.Messages)
	if err != nil {
		return nil, err
	}
	if t.Reconcile != nil {
		messages = json.RawMessage(sqlQueuedReconcileMessages)
	}
	return json.Marshal(sqlInput{Tenant: t.Tenant, User: t.User, QuotaAdmitted: t.QuotaAdmitted, Key: t.Input.Key, Messages: messages, Entries: t.Input.Entries, ResumeAnswers: t.ResumeAnswers, Reconcile: t.Reconcile})
}

func decodeSQLMessages(raw json.RawMessage) ([]schema.Message, error) {
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var messages []schema.Message
	if err := json.Unmarshal(raw, &messages); err != nil {
		return nil, err
	}
	return messages, nil
}

// validateSQLWorkerPlacements checks the exact execution-domain keys in one
// heartbeat. Empty keys are invalid here rather than redundant: an empty task
// placement means unconstrained legacy work, while an empty worker placement
// would not identify any domain a control plane could assign. The count limit
// is shared with the dequeue filter because advertising keys the worker could
// never install in that filter would be false capability evidence.
func validateSQLWorkerPlacements(placements []string) error {
	if len(placements) > maxPlacementFilterKeys {
		return fmt.Errorf("serve: worker heartbeat has %d placements, maximum %d", len(placements), maxPlacementFilterKeys)
	}
	seen := map[string]bool{}
	for _, placement := range placements {
		if placement == "" {
			return errors.New("serve: worker heartbeat placement is required")
		}
		if err := validatePlacementKey(placement); err != nil {
			return err
		}
		if seen[placement] {
			return fmt.Errorf("serve: worker heartbeat placement %q is duplicated", placement)
		}
		seen[placement] = true
	}
	return nil
}

// validateSQLWorkerAgents checks the portable capability payload before it is
// written or trusted after a read. Names are unique because directory consumers
// otherwise cannot tell which placement applies to an agent; placement values
// reuse the queue key contract exactly. Validation is semantic rather than a
// trust boundary: the database belongs to the same service deployment, but
// fail-closed validation prevents a corrupt row from surfacing as ambiguous
// remote execution capability.
func validateSQLWorkerAgents(agents []SQLWorkerAgent) error {
	if len(agents) > maxSQLWorkerAgents {
		return fmt.Errorf("serve: worker heartbeat has %d agents, maximum %d", len(agents), maxSQLWorkerAgents)
	}
	seen := map[string]bool{}
	for _, agent := range agents {
		if err := validateSQLWorkerToken(agent.Name, "agent name"); err != nil {
			return err
		}
		if seen[agent.Name] {
			return fmt.Errorf("serve: worker heartbeat agent %q is duplicated", agent.Name)
		}
		seen[agent.Name] = true
		if err := validatePlacementKey(agent.Placement); err != nil {
			return err
		}
		if len(agent.Metadata) != 0 {
			if len(agent.Metadata) > maxSQLWorkerAgentMetadataBytes {
				return fmt.Errorf("serve: worker heartbeat agent %q metadata is %d bytes, maximum %d", agent.Name, len(agent.Metadata), maxSQLWorkerAgentMetadataBytes)
			}
			trimmed := bytes.TrimSpace(agent.Metadata)
			if len(trimmed) == 0 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' || !json.Valid(trimmed) {
				return fmt.Errorf("serve: worker heartbeat agent %q metadata must be a valid JSON object", agent.Name)
			}
		}
	}
	return nil
}

// validateSQLWorkerHeartbeat validates the replaceable snapshot as a whole.
// Agents may carry placements outside the worker-level filter when a host uses
// per-agent scheduling metadata differently; the framework stores both exact
// declarations rather than silently intersecting operational evidence.
func validateSQLWorkerHeartbeat(heartbeat SQLWorkerHeartbeat) error {
	if err := validateSQLWorkerPlacements(heartbeat.Placements); err != nil {
		return err
	}
	return validateSQLWorkerAgents(heartbeat.Agents)
}

// marshalSQLWorkerHeartbeat canonicalizes the heartbeat payload by sorting
// placements and agent names. Canonical ordering makes repeated heartbeats
// byte-stable, which keeps SQL updates and tests deterministic without
// assigning meaning to scan order.
func marshalSQLWorkerHeartbeat(heartbeat SQLWorkerHeartbeat) (string, error) {
	if err := validateSQLWorkerHeartbeat(heartbeat); err != nil {
		return "", err
	}
	canonical := SQLWorkerHeartbeat{
		Placements: append([]string(nil), heartbeat.Placements...),
		Agents:     append([]SQLWorkerAgent(nil), heartbeat.Agents...),
	}
	// Nil slices marshal as null, while the directory schema is deliberately
	// arrays-only. Keeping empty snapshots as [] lets strict readers distinguish
	// an empty inventory from schema corruption without a schema-version field.
	if canonical.Placements == nil {
		canonical.Placements = []string{}
	}
	if canonical.Agents == nil {
		canonical.Agents = []SQLWorkerAgent{}
	}
	for i := range canonical.Agents {
		if len(canonical.Agents[i].Metadata) == 0 {
			continue
		}
		// Compact metadata so the same logical object heartbeats byte-stably even
		// when a host marshals it with incidental whitespace. Object key order is
		// already deterministic for hosts that encode maps through encoding/json,
		// and preserving the raw object order avoids interpreting fields the
		// framework does not own.
		var compacted bytes.Buffer
		if err := json.Compact(&compacted, canonical.Agents[i].Metadata); err != nil {
			return "", fmt.Errorf("serve: compact worker heartbeat agent %q metadata: %w", canonical.Agents[i].Name, err)
		}
		canonical.Agents[i].Metadata = append(json.RawMessage(nil), compacted.Bytes()...)
		// The byte bound applies to the object as it will actually be embedded
		// and later decoded, not merely to the caller's raw spelling. encoding/json
		// escapes HTML-significant characters in Marshaler output, so a raw object
		// just below the cap can grow several times larger in the stored heartbeat;
		// without this second measurement the write/read validators disagree and
		// one bad accepted row makes the whole directory unreadable.
		embedded, err := json.Marshal(canonical.Agents[i].Metadata)
		if err != nil {
			return "", fmt.Errorf("serve: encode worker heartbeat agent %q metadata: %w", canonical.Agents[i].Name, err)
		}
		if len(embedded) > maxSQLWorkerAgentMetadataBytes {
			return "", fmt.Errorf("serve: worker heartbeat agent %q encoded metadata is %d bytes, maximum %d", canonical.Agents[i].Name, len(embedded), maxSQLWorkerAgentMetadataBytes)
		}
	}
	sort.Strings(canonical.Placements)
	sort.Slice(canonical.Agents, func(i, j int) bool {
		if canonical.Agents[i].Name != canonical.Agents[j].Name {
			return canonical.Agents[i].Name < canonical.Agents[j].Name
		}
		return canonical.Agents[i].Placement < canonical.Agents[j].Placement
	})
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	if len(raw) > maxSQLWorkerHeartbeatBytes {
		return "", fmt.Errorf("serve: worker heartbeat payload is %d bytes, maximum %d", len(raw), maxSQLWorkerHeartbeatBytes)
	}
	return string(raw), nil
}

// HeartbeatWorker upserts one worker's operational capability directory entry.
// The caller must supply a unique process-instance ID, not merely a placement
// key: several workers can intentionally share one placement domain, and using
// the domain itself as the ID would make their heartbeats overwrite each other.
// The database clock is the heartbeat timestamp so entries are comparable even
// when worker machines have small local clock differences. Each successful
// heartbeat also prunes same-scope rows abandoned for more than one day; this
// is bounded operational cleanup, not deletion of workflow evidence.
func (q *SQLQueue) HeartbeatWorker(ctx context.Context, workerID string, heartbeat SQLWorkerHeartbeat) error {
	select {
	case <-q.closed:
		return ErrQueueClosed
	default:
	}
	if err := validateSQLWorkerToken(workerID, "worker id"); err != nil {
		return err
	}
	payload, err := marshalSQLWorkerHeartbeat(heartbeat)
	if err != nil {
		return err
	}
	retentionMS := int64(sqlWorkerRetention / time.Millisecond)
	pruneArgs := q.eqArgs(q.scope)
	pruneArgs = append(pruneArgs, retentionMS)
	if _, err := q.db.ExecContext(ctx, q.query("DELETE FROM serve_workers WHERE "+q.eq("scope")+" AND heartbeat_ms + ? < "+q.nowExpr()), pruneArgs...); err != nil {
		return err
	}
	insert := "INSERT INTO serve_workers (scope,worker_id,capabilities,heartbeat_ms) VALUES (?,?,?," + q.nowExpr() + ")"
	if q.d == log.MySQL {
		insert += " ON DUPLICATE KEY UPDATE capabilities=VALUES(capabilities), heartbeat_ms=VALUES(heartbeat_ms)"
	} else {
		insert += " ON CONFLICT(scope,worker_id) DO UPDATE SET capabilities=excluded.capabilities, heartbeat_ms=excluded.heartbeat_ms"
	}
	_, err = q.db.ExecContext(ctx, q.query(insert), q.scope, workerID, payload)
	return err
}

// ListWorkers returns every retained worker directory entry in this queue
// scope, ordered by worker ID for deterministic control-plane projections. A
// row whose worker crashed remains visible until retention pruning precisely
// because silent disappearance would hide the difference between a graceful
// unregister and a lost executor; callers that need live workers must compare
// HeartbeatAt with their deployment's heartbeat interval.
func (q *SQLQueue) ListWorkers(ctx context.Context) ([]SQLWorkerDirectoryEntry, error) {
	rows, err := q.db.QueryContext(ctx, q.query("SELECT worker_id,capabilities,heartbeat_ms FROM serve_workers WHERE "+q.eq("scope")+" ORDER BY worker_id"), q.eqArgs(q.scope)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SQLWorkerDirectoryEntry{}
	for rows.Next() {
		var entry SQLWorkerDirectoryEntry
		var payload string
		var heartbeatMS int64
		if err := rows.Scan(&entry.ID, &payload, &heartbeatMS); err != nil {
			return nil, err
		}
		if err := validateSQLWorkerToken(entry.ID, "worker id"); err != nil {
			return nil, err
		}
		trimmed := bytes.TrimSpace([]byte(payload))
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return nil, errors.New("serve: decode worker directory heartbeat: payload is not an object")
		}
		var heartbeat SQLWorkerHeartbeat
		if err := json.Unmarshal(trimmed, &heartbeat); err != nil {
			return nil, fmt.Errorf("serve: decode worker directory heartbeat: %w", err)
		}
		if heartbeat.Placements == nil || heartbeat.Agents == nil {
			return nil, errors.New("serve: decode worker directory heartbeat: placements and agents must be arrays")
		}
		if err := validateSQLWorkerHeartbeat(heartbeat); err != nil {
			return nil, err
		}
		entry.Placements = heartbeat.Placements
		entry.Agents = heartbeat.Agents
		entry.HeartbeatAt = time.UnixMilli(heartbeatMS).UTC()
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// RemoveWorker best-effort unregisters one process instance during graceful
// worker shutdown. Failure is intentionally returned rather than hidden, but
// callers should normally join it with other close errors and still rely on
// HeartbeatAt staleness as the crash-safe liveness signal.
func (q *SQLQueue) RemoveWorker(ctx context.Context, workerID string) error {
	if err := validateSQLWorkerToken(workerID, "worker id"); err != nil {
		return err
	}
	_, err := q.db.ExecContext(ctx, q.query("DELETE FROM serve_workers WHERE "+q.eq("scope")+" AND "+q.eq("worker_id")), q.eqArgs(q.scope, workerID)...)
	return err
}

// validateSQLWorkerAssignmentKey checks caller input for active routing
// operations. Unlike an unconstrained queue task placement, an active
// assignment placement must be nonempty: the empty string would say nothing
// about which execution domain is authorized. Decode logic separately accepts
// empty placement only on revoked tombstones, where it means no authorized
// domain because cleanup won the race before first discovery.
func validateSQLWorkerAssignmentKey(agent, placement string) error {
	if err := validateSQLWorkerToken(agent, "assignment agent"); err != nil {
		return err
	}
	if placement == "" {
		return errors.New("serve: worker assignment placement is required")
	}
	return validatePlacementKey(placement)
}

func validateSQLWorkerAssignmentState(state string) error {
	if state != SQLWorkerAssignmentActive && state != SQLWorkerAssignmentRevoked && state != SQLWorkerAssignmentMigrating {
		return fmt.Errorf("serve: worker assignment state %q is invalid", state)
	}
	return nil
}

func decodeSQLWorkerAssignment(agent, placement, state string, revision, createdMS, updatedMS int64) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerToken(agent, "assignment agent"); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if err := validateSQLWorkerAssignmentState(state); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if (state == SQLWorkerAssignmentActive || state == SQLWorkerAssignmentMigrating) && placement == "" {
		return SQLWorkerAssignment{}, fmt.Errorf("serve: %s worker assignment %q has no placement", state, agent)
	}
	if err := validatePlacementKey(placement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if revision < 1 || createdMS <= 0 || updatedMS <= 0 {
		return SQLWorkerAssignment{}, fmt.Errorf("serve: worker assignment %q has invalid revision or timestamps", agent)
	}
	return SQLWorkerAssignment{
		Agent:     agent,
		Placement: placement,
		State:     state,
		Revision:  revision,
		CreatedAt: time.UnixMilli(createdMS).UTC(),
		UpdatedAt: time.UnixMilli(updatedMS).UTC(),
	}, nil
}

func scanSQLWorkerAssignment(scan func(...any) error) (SQLWorkerAssignment, error) {
	var agent, placement, state string
	var revision, createdMS, updatedMS int64
	if err := scan(&agent, &placement, &state, &revision, &createdMS, &updatedMS); err != nil {
		return SQLWorkerAssignment{}, err
	}
	return decodeSQLWorkerAssignment(agent, placement, state, revision, createdMS, updatedMS)
}

// WorkerAssignment returns the durable lifecycle row for one agent in this
// queue scope. The result is authoritative routing metadata, not a liveness
// claim: callers still use worker heartbeats and queue leases to decide whether
// any executor is currently available.
type sqlAssignmentQueryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (q *SQLQueue) workerAssignmentFrom(ctx context.Context, queryer sqlAssignmentQueryRower, agent string) (SQLWorkerAssignment, error) {
	query := "SELECT agent,placement,assignment_state,revision,created_ms,updated_ms FROM serve_worker_assignments WHERE " + q.eq("scope") + " AND " + q.eq("agent")
	args := q.eqArgs(q.scope, agent)
	assignment, err := scanSQLWorkerAssignment(queryer.QueryRowContext(ctx, q.query(query), args...).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return SQLWorkerAssignment{}, fmt.Errorf("%w: %s", ErrWorkerAssignmentNotFound, agent)
	}
	return assignment, err
}

func (q *SQLQueue) WorkerAssignment(ctx context.Context, agent string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerToken(agent, "assignment agent"); err != nil {
		return SQLWorkerAssignment{}, err
	}
	return q.workerAssignmentFrom(ctx, q.db, agent)
}

// ListWorkerAssignments returns every durable assignment row in this scope in
// deterministic agent order. Revoked rows are included deliberately: they are
// the tombstones that distinguish explicit cleanup from never-discovered work.
func (q *SQLQueue) ListWorkerAssignments(ctx context.Context) ([]SQLWorkerAssignment, error) {
	query := "SELECT agent,placement,assignment_state,revision,created_ms,updated_ms FROM serve_worker_assignments WHERE " + q.eq("scope") + " ORDER BY agent"
	rows, err := q.db.QueryContext(ctx, q.query(query), q.eqArgs(q.scope)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SQLWorkerAssignment{}
	for rows.Next() {
		assignment, err := scanSQLWorkerAssignment(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, assignment)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// EnsureWorkerAssignment atomically creates the first active assignment for an
// agent or returns the existing active row when it names the same placement.
// It is intentionally not an upsert: a different placement is a migration
// conflict, and a revoked row is an operator tombstone which automatic service
// discovery must not resurrect. The returned assignment is re-read after the
// insert attempt so concurrent control planes converge on the same durable row.
func (q *SQLQueue) EnsureWorkerAssignment(ctx context.Context, agent, placement string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerAssignmentKey(agent, placement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	insert := "INSERT INTO serve_worker_assignments (scope,agent,placement,assignment_state,revision,created_ms,updated_ms) VALUES (?,?,?,'active',1," + q.nowExpr() + "," + q.nowExpr() + ")"
	if q.d == log.MySQL {
		insert = "INSERT IGNORE" + insert[len("INSERT"):]
	} else {
		insert += " ON CONFLICT(scope,agent) DO NOTHING"
	}
	args := []any{q.scope, agent, placement}
	if _, err := q.db.ExecContext(ctx, q.query(insert), args...); err != nil {
		return SQLWorkerAssignment{}, err
	}
	current, err := q.WorkerAssignment(ctx, agent)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	if current.State == SQLWorkerAssignmentRevoked {
		return current, fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, agent)
	}
	if current.State == SQLWorkerAssignmentMigrating {
		return current, fmt.Errorf("%w: %s", ErrWorkerAssignmentMigrating, agent)
	}
	if current.Placement != placement {
		return current, fmt.Errorf("%w: %s is assigned to a different placement", ErrWorkerAssignmentConflict, agent)
	}
	return current, nil
}

// MigrateWorkerAssignment atomically moves an active assignment from one exact
// placement to another. The compare-and-swap placement predicate is the safety
// mechanism: if cleanup revokes the row or another control plane migrates it
// first, this operation reports the current row instead of silently swapping
// routing authority. Migration changes only durable scheduling metadata; the
// host remains responsible for making the workspace checkout constructible in
// the target execution domain before or after authorizing the move.
func (q *SQLQueue) MigrateWorkerAssignment(ctx context.Context, agent, fromPlacement, toPlacement string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerAssignmentKey(agent, toPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if fromPlacement == "" {
		return SQLWorkerAssignment{}, errors.New("serve: worker assignment source placement is required")
	}
	if err := validatePlacementKey(fromPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET placement=?, revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND " + q.eq("placement") + " AND assignment_state='active'"
	args := append([]any{toPlacement}, q.eqArgs(q.scope, agent, fromPlacement)...)
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, q.query(update), args...)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	// Read inside the same transaction. When the update succeeded its row lock
	// is held until commit, so a revoke/reinstatement cannot slip between the
	// mutation and this response and leave the caller with a stale success.
	current, currentErr := q.workerAssignmentFrom(ctx, tx, agent)
	if affected == 1 {
		if currentErr != nil {
			return SQLWorkerAssignment{}, currentErr
		}
		if err := tx.Commit(); err != nil {
			return SQLWorkerAssignment{}, err
		}
		return current, nil
	}
	if currentErr != nil {
		return SQLWorkerAssignment{}, currentErr
	}
	if current.State == SQLWorkerAssignmentRevoked {
		return current, fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, agent)
	}
	return current, fmt.Errorf("%w: %s is assigned to a different placement than the migration source", ErrWorkerAssignmentConflict, agent)
}

// BeginWorkerAssignmentMigration atomically freezes new input for one active
// assignment without changing its source placement. Keeping the source in the
// row is deliberate: already queued work may continue to drain there, while
// every new admission transaction sees a non-active lifecycle state. The row
// carries no target because checkout/package coordination is host-owned;
// idempotence is therefore limited to a repeated hold of the same source.
func (q *SQLQueue) BeginWorkerAssignmentMigration(ctx context.Context, agent, fromPlacement string) (SQLWorkerAssignment, error) {
	if fromPlacement == "" {
		return SQLWorkerAssignment{}, errors.New("serve: worker assignment source placement is required")
	}
	if err := validatePlacementKey(fromPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if err := validateSQLWorkerToken(agent, "assignment agent"); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET assignment_state='migrating', revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND " + q.eq("placement") + " AND assignment_state='active'"
	args := q.eqArgs(q.scope, agent, fromPlacement)
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, q.query(update), args...)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	current, currentErr := q.workerAssignmentFrom(ctx, tx, agent)
	if affected == 1 {
		if currentErr != nil {
			return SQLWorkerAssignment{}, currentErr
		}
		if err := tx.Commit(); err != nil {
			return SQLWorkerAssignment{}, err
		}
		return current, nil
	}
	if currentErr != nil {
		return SQLWorkerAssignment{}, currentErr
	}
	if current.State == SQLWorkerAssignmentMigrating && current.Placement == fromPlacement {
		// A lost response must be retryable without advancing the lifecycle a
		// second time. The host-level migration record remains responsible for
		// distinguishing which target this hold belongs to.
		return current, nil
	}
	if current.State == SQLWorkerAssignmentRevoked {
		return current, fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, agent)
	}
	return current, fmt.Errorf("%w: %s cannot start migration from that placement", ErrWorkerAssignmentConflict, agent)
}

// CompleteWorkerAssignmentMigration atomically moves a held assignment from
// its source placement to the validated target and reopens admission. Hosts
// must invoke this only after their checkout/artifact migration record proves
// the target is constructible; the queue cannot verify those host bytes.
func (q *SQLQueue) CompleteWorkerAssignmentMigration(ctx context.Context, agent, fromPlacement, toPlacement string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerAssignmentKey(agent, toPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	if fromPlacement == "" {
		return SQLWorkerAssignment{}, errors.New("serve: worker assignment source placement is required")
	}
	if err := validatePlacementKey(fromPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET placement=?, assignment_state='active', revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND " + q.eq("placement") + " AND assignment_state='migrating'"
	args := append([]any{toPlacement}, q.eqArgs(q.scope, agent, fromPlacement)...)
	return q.finishWorkerAssignmentMigration(ctx, agent, update, args, toPlacement, "complete")
}

// AbortWorkerAssignmentMigration releases a migration hold back to its source
// placement when host-owned transport is cancelled or cannot be retried. It is
// idempotent for a lost response because the resulting routing authority is
// exactly the same active source row.
func (q *SQLQueue) AbortWorkerAssignmentMigration(ctx context.Context, agent, fromPlacement string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerAssignmentKey(agent, fromPlacement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET assignment_state='active', revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND " + q.eq("placement") + " AND assignment_state='migrating'"
	args := q.eqArgs(q.scope, agent, fromPlacement)
	return q.finishWorkerAssignmentMigration(ctx, agent, update, args, fromPlacement, "abort")
}

func (q *SQLQueue) finishWorkerAssignmentMigration(ctx context.Context, agent, update string, args []any, expectedPlacement, operation string) (SQLWorkerAssignment, error) {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, q.query(update), args...)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	current, currentErr := q.workerAssignmentFrom(ctx, tx, agent)
	if affected == 1 {
		if currentErr != nil {
			return SQLWorkerAssignment{}, currentErr
		}
		if err := tx.Commit(); err != nil {
			return SQLWorkerAssignment{}, err
		}
		return current, nil
	}
	if currentErr != nil {
		return SQLWorkerAssignment{}, currentErr
	}
	if current.State == SQLWorkerAssignmentActive && current.Placement == expectedPlacement {
		return current, nil
	}
	if current.State == SQLWorkerAssignmentRevoked {
		return current, fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, agent)
	}
	return current, fmt.Errorf("%w: %s cannot %s migration from that placement", ErrWorkerAssignmentConflict, agent, operation)
}

// ReinstateWorkerAssignment explicitly reverses a revoked tombstone and moves
// the assignment to the supplied placement. This is deliberately separate from
// EnsureWorkerAssignment: heartbeat rediscovery may safely recreate only a
// never-before-seen row, while resurrection after cleanup/decommission requires
// an operator-driven lifecycle decision. The same placement compare-and-swap
// rules then apply to later migrations.
func (q *SQLQueue) ReinstateWorkerAssignment(ctx context.Context, agent, placement string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerAssignmentKey(agent, placement); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET placement=?, assignment_state='active', revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND assignment_state='revoked'"
	args := append([]any{placement}, q.eqArgs(q.scope, agent)...)
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, q.query(update), args...)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	// Hold the successful row mutation through the response read for the same
	// reason as migration: revocation must not be able to interleave and make
	// an affirmative reinstatement response describe already-retired routing.
	current, currentErr := q.workerAssignmentFrom(ctx, tx, agent)
	if affected == 1 {
		if currentErr != nil {
			return SQLWorkerAssignment{}, currentErr
		}
		if err := tx.Commit(); err != nil {
			return SQLWorkerAssignment{}, err
		}
		return current, nil
	}
	if currentErr != nil {
		return SQLWorkerAssignment{}, currentErr
	}
	return current, fmt.Errorf("%w: %s is already active", ErrWorkerAssignmentConflict, agent)
}

// RevokeWorkerAssignment tombstones one agent without deleting its history.
// If no assignment exists yet, it creates a revoked row with an empty placement
// so cleanup cannot race ahead of first discovery and then be resurrected by a
// later heartbeat. Revocation is idempotent for operator cleanup retries and
// deliberately wins over any already-completed migration because the update is
// not conditional on a particular placement; a later explicit reinstatement is
// required before discovery can admit new input again.
func (q *SQLQueue) RevokeWorkerAssignment(ctx context.Context, agent string) (SQLWorkerAssignment, error) {
	if err := validateSQLWorkerToken(agent, "assignment agent"); err != nil {
		return SQLWorkerAssignment{}, err
	}
	// Insert the tombstone first. If this cleanup races first discovery, the
	// unique primary key—not application-level ordering—decides which lifecycle
	// fact exists, and the subsequent non-revoked update converts a losing
	// active or migration-hold insert into the same revoked end state.
	insert := "INSERT INTO serve_worker_assignments (scope,agent,placement,assignment_state,revision,created_ms,updated_ms) VALUES (?,?,'','revoked',1," + q.nowExpr() + "," + q.nowExpr() + ")"
	if q.d == log.MySQL {
		insert = "INSERT IGNORE" + insert[len("INSERT"):]
	} else {
		insert += " ON CONFLICT(scope,agent) DO NOTHING"
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	defer tx.Rollback()
	insertArgs := []any{q.scope, agent}
	if _, err := tx.ExecContext(ctx, q.query(insert), insertArgs...); err != nil {
		return SQLWorkerAssignment{}, err
	}
	update := "UPDATE serve_worker_assignments SET assignment_state='revoked', revision=revision+1, updated_ms=" + q.nowExpr() + " WHERE " + q.eq("scope") + " AND " + q.eq("agent") + " AND assignment_state<>'revoked'"
	args := q.eqArgs(q.scope, agent)
	if _, err := tx.ExecContext(ctx, q.query(update), args...); err != nil {
		return SQLWorkerAssignment{}, err
	}
	current, err := q.workerAssignmentFrom(ctx, tx, agent)
	if err != nil {
		return SQLWorkerAssignment{}, err
	}
	if err := tx.Commit(); err != nil {
		return SQLWorkerAssignment{}, err
	}
	return current, nil
}

func (q *SQLQueue) enqueueTx(ctx context.Context, tx *sql.Tx, t Task, raw []byte) error {
	_, err := tx.ExecContext(ctx, q.query(`INSERT INTO serve_queue (scope,id,agent,thread_id,input,enqueued_ms) VALUES (?,?,?,?,?,`+q.nowExpr()+`)`),
		q.scope, t.ID, t.Agent, t.Thread, string(raw))
	if err != nil {
		return err
	}
	// Empty placement deliberately has no side-table row. That one representation
	// covers both intentionally unconstrained new work and legacy rows written
	// before placement existed, so rolling upgrades never need to rewrite or
	// ALTER the historical queue table.
	if t.Placement != "" {
		if _, err := tx.ExecContext(ctx, q.query(`INSERT INTO serve_queue_placement (scope,id,placement) VALUES (?,?,?)`), q.scope, t.ID, t.Placement); err != nil {
			return err
		}
	}
	return q.writeRun(ctx, tx, &Run{ID: t.ID, Agent: t.Agent, Thread: t.Thread, Status: "queued"}, false)
}

// EnqueueWithWorkerAssignment atomically confirms first-placement routing
// authority and publishes one placed remote task. The whole lifecycle check and
// queue publication share one transaction: an already committed revocation or
// migration is observed before insertion, while overlapping lifecycle operations
// linearize either before or after this admission rather than exploiting a gap
// between two independent database writes. If queue insertion fails, the
// transaction also rolls back a first-use assignment so a rejected admission
// cannot leave an orphaned routing claim behind.
func (q *SQLQueue) EnqueueWithWorkerAssignment(ctx context.Context, t Task) error {
	select {
	case <-q.closed:
		return ErrQueueClosed
	default:
	}
	if err := validateSQLWorkerAssignmentKey(t.Agent, t.Placement); err != nil {
		return err
	}
	raw, err := marshalSQLInput(t)
	if err != nil {
		return err
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	insert := "INSERT INTO serve_worker_assignments (scope,agent,placement,assignment_state,revision,created_ms,updated_ms) VALUES (?,?,?,'active',1," + q.nowExpr() + "," + q.nowExpr() + ")"
	// The conflict branch is a semantic no-op but an essential locking write:
	// admission must hold the assignment row exclusively while it validates and
	// publishes queue work. MySQL's INSERT IGNORE takes only a shared duplicate-
	// check lock on an existing row, so two concurrent admissions could both
	// upgrade toward exclusive access and deadlock. PostgreSQL/SQLite expose the
	// same linearization requirement even though their usual timing makes it
	// less visible. Upserting the existing revision never changes routing data,
	// while the winner/loser ordering exactly matches lifecycle mutation order.
	if q.d == log.MySQL {
		insert += " ON DUPLICATE KEY UPDATE revision=revision"
	} else {
		insert += " ON CONFLICT(scope,agent) DO UPDATE SET revision=serve_worker_assignments.revision"
	}
	if _, err := tx.ExecContext(ctx, q.query(insert), q.scope, t.Agent, t.Placement); err != nil {
		return err
	}
	current, err := q.workerAssignmentFrom(ctx, tx, t.Agent)
	if err != nil {
		return err
	}
	if current.State == SQLWorkerAssignmentRevoked {
		return fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, t.Agent)
	}
	if current.State == SQLWorkerAssignmentMigrating {
		return fmt.Errorf("%w: %s", ErrWorkerAssignmentMigrating, t.Agent)
	}
	if current.Placement != t.Placement {
		return fmt.Errorf("%w: %s is assigned to a different placement", ErrWorkerAssignmentConflict, t.Agent)
	}
	if err := q.enqueueTx(ctx, tx, t, raw); err != nil {
		return err
	}
	return tx.Commit()
}

// Enqueue durably adds t.
func (q *SQLQueue) Enqueue(ctx context.Context, t Task) error {
	select {
	case <-q.closed:
		return ErrQueueClosed
	default:
	}
	if err := validatePlacementKey(t.Placement); err != nil {
		return err
	}
	raw, err := marshalSQLInput(t)
	if err != nil {
		return err
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := q.enqueueTx(ctx, tx, t, raw); err != nil {
		return err
	}
	return tx.Commit()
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
	var attempts int64
	suffix := ""
	if q.d != log.SQLite {
		suffix = " FOR UPDATE SKIP LOCKED"
	}
	placementSQL, placementArgs := q.placementSnapshot()
	queryArgs := q.eqArgs(q.scope)
	queryArgs = append(queryArgs, placementArgs...)
	err = tx.QueryRowContext(ctx, q.query(`SELECT id,agent,thread_id,input,lease_until_ms,attempts FROM serve_queue WHERE `+q.eq("scope")+` AND lease_until_ms<`+q.nowExpr()+placementSQL+` ORDER BY enqueued_ms,id LIMIT 1`+suffix), queryArgs...).
		Scan(&t.ID, &t.Agent, &t.Thread, &raw, &leaseUntil, &attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	leaseOwner := id.New("worker")
	updateArgs := []any{leaseOwner}
	updateArgs = append(updateArgs, q.eqArgs(q.scope, t.ID)...)
	updateArgs = append(updateArgs, leaseUntil)
	res, err := tx.ExecContext(ctx, q.query(`UPDATE serve_queue SET owner=?, lease_until_ms=`+q.expiryExpr()+`, attempts=attempts+1 WHERE `+q.eq("scope")+` AND `+q.eq("id")+` AND lease_until_ms=?`),
		updateArgs...)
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
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	// ResumeAnswers is interface-valued user JSON. Preserve integer spellings
	// exactly across the durable queue round trip; decoding them as float64
	// could make a retried approval edit execute different tool arguments.
	dec.UseNumber()
	if err := dec.Decode(&in); err != nil {
		return nil, false, err
	}
	if in.Reconcile != nil {
		if !bytes.Equal(bytes.TrimSpace(in.Messages), []byte(sqlQueuedReconcileMessages)) {
			return nil, false, errors.New("queued reconcile row lacks its compatibility sentinel")
		}
	} else {
		messages, err := decodeSQLMessages(in.Messages)
		if err != nil {
			return nil, false, err
		}
		t.Input.Messages = messages
	}
	t.Tenant = in.Tenant
	t.User = in.User
	t.QuotaAdmitted = in.QuotaAdmitted
	t.Input.Key = in.Key
	t.Input.Entries = in.Entries
	t.ResumeAnswers = in.ResumeAnswers
	t.Reconcile = in.Reconcile
	placement, err := q.readPlacement(ctx, tx, t.ID)
	if err != nil {
		return nil, false, err
	}
	t.Placement = placement
	if err := q.writeRun(ctx, tx, &Run{ID: t.ID, Agent: t.Agent, Thread: t.Thread, Status: "running"}, false); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return &sqlLease{q: q, task: t, owner: leaseOwner, attempts: attempts + 1}, true, nil
}

// readPlacement returns the side-table constraint for one leased queue row.
// Missing metadata is the portable representation of an unconstrained task,
// including every row written before placement-aware workers existed.
func (q *SQLQueue) readPlacement(ctx context.Context, tx *sql.Tx, taskID string) (string, error) {
	var placement string
	err := tx.QueryRowContext(ctx, q.query(`SELECT placement FROM serve_queue_placement WHERE `+q.eq("scope")+` AND `+q.eq("id")+` LIMIT 1`), q.eqArgs(q.scope, taskID)...).Scan(&placement)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return placement, nil
}

// deletePlacement removes routing metadata together with its queue row. The
// helper is idempotent because empty-placement tasks intentionally have no row.
func (q *SQLQueue) deletePlacement(ctx context.Context, tx *sql.Tx, taskID string) error {
	_, err := tx.ExecContext(ctx, q.query(`DELETE FROM serve_queue_placement WHERE `+q.eq("scope")+` AND `+q.eq("id")), q.eqArgs(q.scope, taskID)...)
	return err
}

// CancelTask removes a queued or leased task, making cancellation durable:
// a crashed worker cannot cause the task to be retried. It is idempotent.
func (q *SQLQueue) CancelTask(ctx context.Context, id string) error {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var queued, recorded int
	if err := tx.QueryRowContext(ctx, q.query("SELECT COUNT(*) FROM serve_queue WHERE "+q.eq("scope")+" AND "+q.eq("id")), q.eqArgs(q.scope, id)...).Scan(&queued); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, q.query("SELECT COUNT(*) FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("id")), q.eqArgs(q.scope, id)...).Scan(&recorded); err != nil {
		return err
	}
	if queued+recorded == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, q.query("DELETE FROM serve_queue WHERE "+q.eq("scope")+" AND "+q.eq("id")), q.eqArgs(q.scope, id)...); err != nil {
		return err
	}
	if err := q.deletePlacement(ctx, tx, id); err != nil {
		return err
	}
	if err := q.writeRun(ctx, tx, &Run{ID: id, Status: "cancelled"}, true); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	q.pruneRuns(context.Background())
	return nil
}

// Close stops Dequeue callers. It does not close the underlying database.
func (q *SQLQueue) Close() error {
	q.once.Do(func() { close(q.closed) })
	return nil
}

type sqlLease struct {
	q        *SQLQueue
	task     Task
	owner    string
	attempts int64
}

func (l *sqlLease) Task() Task { return l.task }

func (l *sqlLease) Renew(ctx context.Context) error {
	tx, err := l.q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, l.q.query("UPDATE serve_queue SET lease_until_ms="+l.q.expiryExpr()+" WHERE "+l.q.eq("scope")+" AND "+l.q.eq("id")+" AND "+l.q.eq("owner")), l.q.eqArgs(l.q.scope, l.task.ID, l.owner)...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		// MySQL's default client protocol counts changed rather than matched
		// rows. When dequeue and an immediate renewal compute the same millisecond
		// expiry, the UPDATE above is a no-op even though this lease is still
		// owned by us. Distinguish that unchanged row from cancellation or owner
		// theft inside the same transaction: a matching UPDATE has already locked
		// the row, so the existence check cannot observe ownership changing in
		// between. Other dialects normally never take this branch because they
		// report matched rows, but the semantics are identical if they do.
		var exists int
		err := tx.QueryRowContext(ctx, l.q.query("SELECT 1 FROM serve_queue WHERE "+l.q.eq("scope")+" AND "+l.q.eq("id")+" AND "+l.q.eq("owner")+" LIMIT 1"), l.q.eqArgs(l.q.scope, l.task.ID, l.owner)...).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrQueueLeaseLost
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Release returns a still-owned row to the shared queue without recording a
// terminal execution result. It is used for placement/registration misses, not
// ordinary agent failures. The owner predicate provides the same ownership
// guarantee as Done: if cancellation removed the row or another owner replaced
// this lease, the release fails closed instead of resurrecting that work. The
// operational row is restored to queued in the same transaction when possible;
// terminal shared state (notably cancellation) is preserved by writeRun.
func (l *sqlLease) Release(ctx context.Context) error {
	tx, err := l.q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// A released registration miss can otherwise become a tight dequeue/release
	// loop when no worker on the host can construct that agent yet. Keep the row
	// durable but hide it for a small attempt-proportional backoff. This is not
	// lease ownership: the owner is cleared atomically below, so any worker may
	// claim the row once the backoff expires. The 2s cap bounds recovery delay
	// while still preventing a permanently unconstructible agent from turning
	// every idle worker into a database hot loop.
	backoffMs := int64(50)
	if l.attempts >= 40 {
		backoffMs = 2000
	} else if l.attempts > 1 {
		backoffMs = l.attempts * 50
	}
	res, err := tx.ExecContext(ctx, l.q.query("UPDATE serve_queue SET owner='', lease_until_ms=("+l.q.nowExpr()+"+?) WHERE "+l.q.eq("scope")+" AND "+l.q.eq("id")+" AND "+l.q.eq("owner")), append([]any{backoffMs}, l.q.eqArgs(l.q.scope, l.task.ID, l.owner)...)...)
	if err != nil {
		return err
	}
	if err := leaseRowsAffected(res); err != nil {
		return err
	}
	if err := l.q.writeRun(ctx, tx, &Run{ID: l.task.ID, Agent: l.task.Agent, Thread: l.task.Thread, Status: "queued"}, true); err != nil {
		return err
	}
	return tx.Commit()
}

func (l *sqlLease) RenewInterval() time.Duration { return l.q.ttl / 3 }

func (l *sqlLease) Done(ctx context.Context) error {
	tx, err := l.q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, l.q.query("DELETE FROM serve_queue WHERE "+l.q.eq("scope")+" AND "+l.q.eq("id")+" AND "+l.q.eq("owner")), l.q.eqArgs(l.q.scope, l.task.ID, l.owner)...)
	if err != nil {
		return err
	}
	if err := leaseRowsAffected(res); err != nil {
		return err
	}
	if err := l.q.deletePlacement(ctx, tx, l.task.ID); err != nil {
		return err
	}
	if err := l.q.writeRun(ctx, tx, &Run{ID: l.task.ID, Status: "done"}, true); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	l.q.pruneRuns(context.Background())
	return nil
}

// DoneRun acknowledges the lease and records its terminal state atomically.
func (l *sqlLease) DoneRun(ctx context.Context, run *Run) error {
	tx, err := l.q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, l.q.query("DELETE FROM serve_queue WHERE "+l.q.eq("scope")+" AND "+l.q.eq("id")+" AND "+l.q.eq("owner")), l.q.eqArgs(l.q.scope, l.task.ID, l.owner)...)
	if err != nil {
		return err
	}
	if err := leaseRowsAffected(res); err != nil {
		return err
	}
	if err := l.q.deletePlacement(ctx, tx, l.task.ID); err != nil {
		return err
	}
	if err := l.q.writeRun(ctx, tx, run, false); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	l.q.pruneRuns(context.Background())
	return nil
}

func (q *SQLQueue) writeRun(ctx context.Context, tx *sql.Tx, run *Run, keepTerminal bool) error {
	var existingAgent, existingThread, existingStatus string
	lock := ""
	if q.d != log.SQLite {
		lock = " FOR UPDATE"
	}
	err := tx.QueryRowContext(ctx, q.query("SELECT agent,thread_id,run_status FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("id")+lock), q.eqArgs(q.scope, run.ID)...).Scan(&existingAgent, &existingThread, &existingStatus)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if keepTerminal && err == nil && terminalRun(existingStatus) {
		return nil
	}
	var result string
	if run.Result != nil {
		raw, err := json.Marshal(run.Result)
		if err != nil {
			return err
		}
		result = string(raw)
	}
	if _, err := tx.ExecContext(ctx, q.query("DELETE FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("id")), q.eqArgs(q.scope, run.ID)...); err != nil {
		return err
	}
	agentName, thread := run.Agent, run.Thread
	if agentName == "" {
		agentName = existingAgent
	}
	if thread == "" {
		thread = existingThread
	}
	_, err = tx.ExecContext(ctx, q.query(`INSERT INTO serve_runs (scope,id,agent,thread_id,run_status,run_result,run_error,updated_ms) VALUES (?,?,?,?,?,?,?,`+q.nowExpr()+`)`),
		q.scope, run.ID, agentName, thread, run.Status, result, run.Error)
	return err
}

// QueuedAnswerKeys returns the distinct, sorted keys of answers still in
// this queue, including live leases. Acknowledgement and cancellation remove
// the queue row. Terminal run history must never keep an approval disabled.
func (q *SQLQueue) QueuedAnswerKeys(ctx context.Context, thread string) ([]string, error) {
	rows, err := q.db.QueryContext(ctx, q.query("SELECT input FROM serve_queue WHERE "+q.eq("scope")+" AND "+q.eq("thread_id")), q.eqArgs(q.scope, thread)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := make(map[string]struct{})
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item struct {
			Answers map[string]json.RawMessage `json:"resume_answers"`
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("serve: read queued answer keys: %w", err)
		}
		for key := range item.Answers {
			keys[key] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out, nil
}

// Runs returns every currently retained operational row for thread. The SQL
// table is shared runner state rather than durable workflow history: terminal
// rows are pruned by pruneRuns, while queued/running rows remain visible so a
// console restarted in another process can still discover work that may be
// cancelled. Results are deliberately not decoded here because list clients
// need the bounded RunSummary shape and active rows normally have no result.
func (q *SQLQueue) Runs(ctx context.Context, thread string) ([]RunSummary, error) {
	// Keep the operational listing bounded even if crashed workers leave
	// running rows behind forever: those rows are deliberately excluded from
	// terminal pruning because a live worker may still own them. Newest rows
	// are the useful cancellation/discovery candidates, so the cap cannot turn
	// into an unbounded scan or hide fresh work behind ancient stale rows.
	return queryRunSummaries(ctx, q.db, q.query("SELECT id,agent,thread_id,run_status,run_error FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("thread_id")+" ORDER BY updated_ms DESC,id DESC LIMIT 1024"), q.eqArgs(q.scope, thread)...)
}

// RunsForAgent returns operational rows for one agent across every thread.
// Active rows are never truncated: destructive workspace guards use this
// projection to rule out work which could still write after a rollback, and a
// cap ordered by recency could hide an old crashed-but-recoverable running row.
// Terminal rows remain bounded because they are useful only for operational
// context, not for that safety decision.
func (q *SQLQueue) RunsForAgent(ctx context.Context, agentName string) ([]RunSummary, error) {
	activeRuns, err := queryRunSummaries(ctx, q.db, q.query("SELECT id,agent,thread_id,run_status,run_error FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("agent")+" AND run_status NOT IN ('done','paused','outcome_unknown','failed','cancelled') ORDER BY updated_ms DESC,id DESC"), q.eqArgs(q.scope, agentName)...)
	if err != nil {
		return nil, err
	}
	terminalRuns, err := queryRunSummaries(ctx, q.db, q.query("SELECT id,agent,thread_id,run_status,run_error FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("agent")+" AND run_status IN ('done','paused','outcome_unknown','failed','cancelled') ORDER BY updated_ms DESC,id DESC LIMIT 1024"), q.eqArgs(q.scope, agentName)...)
	if err != nil {
		return nil, err
	}
	return append(activeRuns, terminalRuns...), nil
}

// queryRunSummaries fully drains and closes one rows result before returning.
// Some SQL integration tests deliberately cap the database at one connection;
// deferring closure across the active/terminal pair of queries could therefore
// turn an otherwise simple implementation into a self-deadlock.
func queryRunSummaries(ctx context.Context, db *sql.DB, query string, args ...any) ([]RunSummary, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRunSummaries(rows)
}

func scanRunSummaries(rows *sql.Rows) ([]RunSummary, error) {
	out := []RunSummary{}
	for rows.Next() {
		var run RunSummary
		var runErr sql.NullString
		if err := rows.Scan(&run.ID, &run.Agent, &run.Thread, &run.Status, &runErr); err != nil {
			return nil, err
		}
		run.Error = runErr.String
		out = append(out, run)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Run returns the shared terminal or in-flight state for id.
func (q *SQLQueue) Run(ctx context.Context, id string) (*Run, error) {
	var r Run
	var result, runErr sql.NullString
	err := q.db.QueryRowContext(ctx, q.query("SELECT id,agent,thread_id,run_status,run_result,run_error FROM serve_runs WHERE "+q.eq("scope")+" AND "+q.eq("id")), q.eqArgs(q.scope, id)...).
		Scan(&r.ID, &r.Agent, &r.Thread, &r.Status, &result, &runErr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNotFound("run")
	}
	if err != nil {
		return nil, err
	}
	if result.Valid && result.String != "" {
		r.Result = &agent.Result{}
		if err := json.Unmarshal([]byte(result.String), r.Result); err != nil {
			return nil, err
		}
	}
	r.Error = runErr.String
	return &r, nil
}

func (q *SQLQueue) pruneRuns(ctx context.Context) {
	day := int64(24 * time.Hour / time.Millisecond)
	_, _ = q.db.ExecContext(ctx, q.query(fmt.Sprintf("DELETE FROM serve_runs WHERE "+q.eq("scope")+" AND run_status IN ('done','paused','outcome_unknown','failed','cancelled') AND updated_ms<(%s-%d)", q.nowExpr(), day)), q.eqArgs(q.scope)...)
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
var _ RunListingQueue = (*SQLQueue)(nil)
var _ RunAgentListingQueue = (*SQLQueue)(nil)
var _ Lease = (*sqlLease)(nil)
var _ ReleasingLease = (*sqlLease)(nil)
