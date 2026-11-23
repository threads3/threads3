// Package store defines the backend-agnostic persistence contract for the
// runtime: record types, the transaction surface and domain error
// semantics. Concrete adapters (e.g. SQLite) implement it.
package store

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Run statuses.
const (
	RunQueued    = "queued"
	RunRunning   = "running"
	RunWaiting   = "waiting"
	RunDraining  = "draining"
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	RunCancelled = "cancelled"
)

// Run wait reasons.
const (
	WaitApproval  = "approval"
	WaitReconcile = "reconcile"
	WaitInput     = "input"
	// WaitSubagents: the run ended its turn while background sub-agents
	// (task run_in_background) were still active; it resumes when they end.
	WaitSubagents = "subagents"
	// WaitChild: a graph agent node's sub-agent waits for a person
	// (approval, ask_user, reconcile); the graph resumes when it moves on.
	WaitChild = "child"
)

// Task dispatch policies.
const (
	DispatchActive = "active"
	DispatchHeld   = "held"
)

// Input modes and statuses.
const (
	InputSteer   = "steer"
	InputEnqueue = "enqueue"

	InputQueued    = "queued"
	InputClaimed   = "claimed"
	InputAccepted  = "accepted"
	InputApplied   = "applied"
	InputWithdrawn = "withdrawn"
)

// Call statuses.
const (
	CallPrepared         = "prepared"
	CallAwaitingApproval = "awaiting_approval"
	CallDispatching      = "dispatching"
	CallSucceeded        = "succeeded"
	CallFailed           = "failed"
	CallUnknown          = "unknown"
	CallDenied           = "denied"
	CallCancelled        = "cancelled"
)

// Approval decisions.
const (
	ApprovalPending  = "pending"
	ApprovalApproved = "approved"
	ApprovalDenied   = "denied"
	ApprovalExpired  = "expired"
)

// TerminalRunStatuses is the set after which a run never changes.
var TerminalRunStatuses = []string{RunSucceeded, RunFailed, RunCancelled}

// TerminalRun reports whether status is a terminal run status.
func TerminalRun(status string) bool {
	for _, s := range TerminalRunStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// CallHasResult reports whether the call reached an outcome worth
// reporting back to the model.
func CallHasResult(status string) bool {
	switch status {
	case CallSucceeded, CallFailed, CallDenied, CallCancelled:
		return true
	default:
		return false
	}
}

// ErrorInfo is the persisted form of a terminal run error.
type ErrorInfo struct {
	Code    schema.Code `json:"code"`
	Message string      `json:"message"`
}

// TaskRecord is a durable task: a sequence of runs sharing a context.
type TaskRecord struct {
	Scope          string    `json:"scope"`
	ID             string    `json:"id"`
	DispatchPolicy string    `json:"dispatch_policy"` // active | held
	QueueSeq       int64     `json:"queue_seq"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// RunRecord is one execution of an agent loop inside a task.
type RunRecord struct {
	Scope         string `json:"scope"`
	ID            string `json:"id"`
	TaskID        string `json:"task_id"`
	PreviousRunID string `json:"previous_run_id,omitempty"`
	// ParentRunID/ParentCallID identify the `task` tool call that
	// spawned this run (sub-agent runs only).
	ParentRunID  string `json:"parent_run_id,omitempty"`
	ParentCallID string `json:"parent_call_id,omitempty"`
	// Principal is who the run acts for (e.g. "user:<id>", "key:<id>"),
	// set at creation and never changed; "" = unattributed (single-user
	// hosts). history_search only reads runs of the same principal.
	Principal        string           `json:"principal,omitempty"`
	Status           string           `json:"status"`
	WaitReason       string           `json:"wait_reason,omitempty"`
	Version          int64            `json:"version"`
	OwnerEpoch       int64            `json:"owner_epoch"`
	Turn             int              `json:"turn"`
	Definition       agent.Definition `json:"definition"`
	DefinitionDigest string           `json:"definition_digest"`
	// Usage accumulates model usage across turns. Known is false when any
	// contributing call reported unknown usage.
	Usage schema.Usage `json:"usage"`
	// ActiveTime accumulates wall time spent in the running state;
	// serialized as nanoseconds.
	ActiveTime time.Duration `json:"active_time"`
	Result     string        `json:"result,omitempty"`
	// Output is the canonical JSON of a structured final answer
	// (Definition.Output); nil when the run has no structured output.
	Output json.RawMessage `json:"output,omitempty"`
	Error  *ErrorInfo      `json:"error,omitempty"`
	// ContextStartSeq is the first message seq of the active context
	// (0/1 = from the beginning); set by compaction.
	ContextStartSeq int64      `json:"context_start_seq,omitempty"`
	CancelRequested bool       `json:"cancel_requested,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

// MessageRecord is a persisted message of a run.
type MessageRecord struct {
	RunID   string         `json:"run_id"`
	Seq     int64          `json:"seq"`
	Message schema.Message `json:"message"`
}

// InputRecord is a user-supplied steer or enqueue payload.
type InputRecord struct {
	Scope       string         `json:"scope"`
	ID          string         `json:"id"`
	TaskID      string         `json:"task_id"`
	TargetRun   string         `json:"target_run,omitempty"` // steer inputs
	Mode        string         `json:"mode"`                 // steer | enqueue
	Status      string         `json:"status"`               // queued | claimed | accepted | applied | withdrawn
	QueueSeq    int64          `json:"queue_seq"`
	PayloadHash string         `json:"payload_hash"`
	Content     []schema.Block `json:"content"`
	CreatedAt   time.Time      `json:"created_at"`
}

// CallRecord is a tool call proposed by the model.
type CallRecord struct {
	Scope    string          `json:"scope"`
	RunID    string          `json:"run_id"`
	Turn     int             `json:"turn"`
	Idx      int             `json:"idx"` // position within the proposing assistant message
	CallID   string          `json:"call_id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	ArgsHash string          `json:"args_hash"`
	Effect   tool.Effect     `json:"effect"`
	// Idempotent mirrors Spec.Idempotent for recovery decisions.
	Idempotent bool         `json:"idempotent"`
	Status     string       `json:"status"`
	Attempt    int          `json:"attempt"`
	Result     *tool.Result `json:"result,omitempty"`
	// Note carries auxiliary information (e.g. resolution provenance).
	Note      string    `json:"note,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ApprovalRecord is a pending or resolved approval for a call.
type ApprovalRecord struct {
	Scope    string `json:"scope"`
	CallID   string `json:"call_id"`
	RunID    string `json:"run_id"`
	ArgsHash string `json:"args_hash"`
	Decision string `json:"decision"` // pending | approved | denied | expired
	Actor    string `json:"actor,omitempty"`
	Version  int64  `json:"version"`
	// ExpiresAt is when a pending approval lapses; nil means never.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	DecidedAt *time.Time `json:"decided_at,omitempty"`
}

// RequestRecord is a dedup entry for idempotent mutating APIs.
type RequestRecord struct {
	Scope    string          `json:"scope"`
	Route    string          `json:"route"`
	Key      string          `json:"key"`
	BodyHash string          `json:"body_hash"`
	Response json.RawMessage `json:"response"`
}

// EventQuery selects persisted events.
type EventQuery struct {
	Scope    string `json:"scope"`
	RunID    string `json:"run_id"`
	AfterSeq int64  `json:"after_seq"` // exclusive lower bound
	Limit    int    `json:"limit"`     // 0 = no limit
}

// Store is the durable surface used by the runtime.
type Store interface {
	// Transact runs fn inside a single atomic transaction. If fn returns
	// an error, all writes roll back.
	Transact(ctx context.Context, fn func(Tx) error) error
	// ReadRun loads a run record.
	ReadRun(ctx context.Context, scope, runID string) (RunRecord, error)
	// ReadEvents loads persisted events in seq order.
	ReadEvents(ctx context.Context, q EventQuery) ([]schema.Event, error)
	// Close releases resources.
	Close() error
}

// KernelStore is the minimal persistence contract required by library-mode
// kernel components (checkpoints, thread leases, and long-term KV store)
// without pulling in engine domain tables (tasks, runs, messages,
// approvals, graph steps). Any full Store can be adapted via KernelStoreOf.
type KernelStore interface {
	TransactKernel(ctx context.Context, fn func(KernelTx) error) error
	ReadKernel(ctx context.Context, fn func(KernelTx) error) error
	Close() error
}

// KernelStoreOf adapts a full Store to the minimal KernelStore interface,
// using Reader.Read when available for read-only transactions.
func KernelStoreOf(st Store) KernelStore {
	if st == nil {
		return nil
	}
	return kernelStoreAdapter{st: st}
}

type kernelStoreAdapter struct{ st Store }

func (a kernelStoreAdapter) TransactKernel(ctx context.Context, fn func(KernelTx) error) error {
	return a.st.Transact(ctx, func(tx Tx) error { return fn(tx.Kernel()) })
}

func (a kernelStoreAdapter) ReadKernel(ctx context.Context, fn func(KernelTx) error) error {
	if r, ok := a.st.(interface {
		Read(context.Context, func(Tx) error) error
	}); ok {
		return r.Read(ctx, func(tx Tx) error { return fn(tx.Kernel()) })
	}
	return a.st.Transact(ctx, func(tx Tx) error { return fn(tx.Kernel()) })
}

func (a kernelStoreAdapter) Close() error { return a.st.Close() }

// Tx is the domain-level transaction surface.
type Tx interface {
	Meta() MetaTx
	Tasks() TaskTx
	Runs() RunTx
	Messages() MessageTx
	Inputs() InputTx
	Calls() CallTx
	Approvals() ApprovalTx
	Events() EventTx
	Requests() RequestTx
	BlobRefs() BlobRefTx
	Manifests() ManifestTx
	Resources() ResourceTx
	Memories() MemoryTx
	Reconciliations() ReconciliationTx
	Graph() GraphTx
	Kernel() KernelTx
}

// KernelCheckpointRecord is one kernel checkpoint (kernel/checkpoint
// Checkpoint as JSON in Body). Seq orders a thread's checkpoints
// (insertion order: the latest is the highest).
type KernelCheckpointRecord struct {
	Scope, ThreadID, ID string
	Seq                 int64
	Body                json.RawMessage
}

// KernelRecord is a pending record of a kernel checkpoint.
type KernelRecord struct {
	TaskID string
	Kind   string
	Data   json.RawMessage
}

// KernelThreadRecords is an optional KernelTx capability: every record of
// a thread by checkpoint id (per task in insertion order) in one query.
type KernelThreadRecords interface {
	ThreadRecords(ctx context.Context, scope, threadID string) (map[string][]KernelRecord, error)
}

// KernelTx persists kernel threads next to the domain tables, so a node
// can commit its outcome together with domain writes in one transaction.
type KernelTx interface {
	// PutCheckpoint inserts a checkpoint, assigning Seq; (scope, thread,
	// id) is unique.
	PutCheckpoint(ctx context.Context, rec *KernelCheckpointRecord) error
	// GetCheckpoint loads a checkpoint (id "" = the latest); absent ones
	// yield schema.CodeNotFound.
	GetCheckpoint(ctx context.Context, scope, threadID, id string) (KernelCheckpointRecord, error)
	// ListCheckpoints returns up to limit checkpoints (0 = all), newest first.
	ListCheckpoints(ctx context.Context, scope, threadID string, limit int) ([]KernelCheckpointRecord, error)
	// PutRecord appends a record to a checkpoint (ordered per task).
	PutRecord(ctx context.Context, scope, threadID, checkpointID string, r KernelRecord) error
	// Records returns a checkpoint's records, per task in insertion order.
	Records(ctx context.Context, scope, threadID, checkpointID string) ([]KernelRecord, error)
	// DeleteThread removes a thread's checkpoints and records.
	DeleteThread(ctx context.Context, scope, threadID string) error
	// DeleteThreadTree removes threadID and every thread named below it
	// ("<threadID>/…": nested workflow threads, sub-agent threads).
	DeleteThreadTree(ctx context.Context, scope, threadID string) error
	// DeleteCheckpoints removes some of a thread's checkpoints and their
	// records (history pruning).
	DeleteCheckpoints(ctx context.Context, scope, threadID string, ids []string) error
	// Lease takes or renews the thread's lease for owner until now+ttl:
	// true when the thread had no lease, an expired one (before now) or
	// one of owner's; false when another owner holds it. Times come from
	// the caller's clock (hosts sharing a store need clock skew << ttl).
	Lease(ctx context.Context, scope, threadID, owner string, now time.Time, ttl time.Duration) (bool, error)
	// HoldsLease reports whether owner holds the thread's lease (expired
	// or not, as long as nobody took it over).
	HoldsLease(ctx context.Context, scope, threadID, owner string) (bool, error)
	// ReleaseLease drops owner's lease (no-op when another owner holds it).
	ReleaseLease(ctx context.Context, scope, threadID, owner string) error

	// KVPut creates or replaces a long-term store item (kernel/kvstore);
	// a replacement keeps CreatedAt.
	KVPut(ctx context.Context, rec *KVRecord) error
	// KVGet loads an item; absent ones yield schema.CodeNotFound.
	KVGet(ctx context.Context, scope, namespace, key string) (KVRecord, error)
	// KVDelete removes an item (absent is not an error).
	KVDelete(ctx context.Context, scope, namespace, key string) error
	// KVList returns the items whose namespace is prefix or below it
	// (prefix "" = all of scope), narrowed by q in the database.
	KVList(ctx context.Context, scope, prefix string, q KVListQuery) ([]KVRecord, error)
	// KVTouch moves an item's expiry (TTL refresh on read); absent items
	// are not an error.
	KVTouch(ctx context.Context, scope, namespace, key string, expires time.Time) error
	// KVSweep deletes the items of scope that expired before now and
	// reports how many.
	KVSweep(ctx context.Context, scope string, now time.Time) (int64, error)
}

// KVListQuery narrows KVList: only items whose lower-cased index text
// contains one of Words (none = all); with Limit > 0 the newest
// (updated) first, Offset skipped, at most Limit (else no particular
// order); NoVectors leaves Vector empty. Near (with Limit) asks for the
// Limit items whose embedding is closest (cosine) to it — honored by
// stores with vector search (PostgreSQL + pgvector), ignored by others
// (which then return every candidate; callers rank in process). Filter
// keeps items whose top-level value fields equal the given JSON values
// (scalars exactly; objects and arrays may return a superset — callers
// re-check). AliveAt (non-zero) drops items expired at that time.
type KVListQuery struct {
	Words         []string
	Limit, Offset int
	NoVectors     bool
	Near          []float32
	Filter        map[string]json.RawMessage
	AliveAt       time.Time
}

// KVFilterExact reports whether every filter value is a scalar the
// database compares exactly (so it may page a filtered listing).
func KVFilterExact(filter map[string]json.RawMessage) bool {
	for k, raw := range filter {
		var v any
		if strings.ContainsAny(k, `"\`) || json.Unmarshal(raw, &v) != nil {
			return false
		}
		switch v.(type) {
		case nil, bool, string, float64:
		default:
			return false
		}
	}
	return true
}

// KVRecord is one long-term store item: Namespace is the labels joined
// by "/", Vector the embedding as a JSON array (or empty). ExpiresAt
// (zero = never) and TTL (the lifetime a refresh grants again) are set
// for items stored with a TTL.
type KVRecord struct {
	Scope, Namespace, Key string
	Value                 json.RawMessage
	IndexText             string
	Vector                json.RawMessage
	CreatedAt, UpdatedAt  time.Time
	ExpiresAt             time.Time
	TTL                   time.Duration
}

// Savepointer is an optional Tx capability for nested savepoints: fn
// runs inside a savepoint; when it fails, the savepoint is rolled back
// while the outer transaction stays usable. Needed where the runtime
// recovers from an expected constraint violation mid-transaction —
// PostgreSQL aborts the whole tx on any statement error, so a plain
// catch-and-continue does not work there.
type Savepointer interface {
	// Savepoint runs fn inside a savepoint scoped to this transaction.
	Savepoint(ctx context.Context, fn func(Tx) error) error
}

// MetaTx manages instance metadata.
type MetaTx interface {
	// SchemaVersion returns the persisted schema version.
	SchemaVersion(ctx context.Context) (int, error)
	// Epoch returns the current coordinator epoch.
	Epoch(ctx context.Context) (int64, error)
	// NextEpoch increments and returns the coordinator epoch.
	NextEpoch(ctx context.Context) (int64, error)
}

// Liveness is implemented by stores that let several engines share one
// database (design 20, multi-instance): each engine incarnation (epoch)
// heartbeats; a run owned by an epoch whose heartbeat expired is recovered
// by any live engine. Single-coordinator stores (SQLite) do not implement it.
type Liveness interface {
	// Heartbeat records that epoch is alive until the given time.
	Heartbeat(ctx context.Context, epoch int64, until time.Time) error
	// DeadEpochs lists epochs whose heartbeat expired before now.
	DeadEpochs(ctx context.Context, now time.Time) ([]int64, error)
	// LiveEpochs lists epochs whose heartbeat has not expired.
	LiveEpochs(ctx context.Context, now time.Time) ([]int64, error)
	// Forget drops an epoch's heartbeat (its runs were recovered, or it closed).
	Forget(ctx context.Context, epoch int64) error
}

// Notifier is implemented by stores that announce committed run changes
// to every engine sharing the database (design 20: PostgreSQL
// LISTEN/NOTIFY). It only lowers latency — engines still poll, so a lost
// notification delays but never loses anything.
type Notifier interface {
	// Listen delivers changed runs (new events, run row updates) after
	// commit until ctx ends or the connection fails; the channel closes
	// then (callers reconnect with backoff).
	Listen(ctx context.Context) (<-chan RunChange, error)
}

// RunChange names a run another (or this) engine changed.
type RunChange struct {
	Scope, RunID string
}

// TaskTx manages tasks.
type TaskTx interface {
	// Get loads a task; absent tasks yield schema.CodeNotFound.
	Get(ctx context.Context, scope, id string) (TaskRecord, error)
	// Ensure returns the existing task or creates it (dispatch_policy
	// active).
	Ensure(ctx context.Context, scope, id string) (TaskRecord, error)
	// SetDispatchPolicy updates the dispatch policy.
	SetDispatchPolicy(ctx context.Context, scope, id, policy string) error
	// NextQueueSeq allocates the next task queue sequence.
	NextQueueSeq(ctx context.Context, scope string) (int64, error)
}

// RunTx manages runs. At most one non-terminal run exists per task,
// enforced atomically by the backend.
type RunTx interface {
	// Create inserts a run; it fails with schema.CodeTaskBusy when the
	// task already has a non-terminal run.
	Create(ctx context.Context, rec *RunRecord) error
	// Get loads a run; absent runs yield schema.CodeNotFound.
	Get(ctx context.Context, scope, id string) (RunRecord, error)
	// Update writes rec when rec.Version equals expectedVersion, then
	// bumps Version. A mismatch fails with schema.CodeStateConflict.
	Update(ctx context.Context, rec *RunRecord, expectedVersion int64) error
	// ListByStatus returns runs in any of the given statuses, oldest
	// first.
	ListByStatus(ctx context.Context, scope string, status []string) ([]RunRecord, error)
	// ListByTask returns a task's runs, oldest first.
	ListByTask(ctx context.Context, scope, taskID string) ([]RunRecord, error)
	// LatestByTask returns the task's most recent run.
	LatestByTask(ctx context.Context, scope, taskID string) (RunRecord, bool, error)
	// ListRecent returns the newest runs overall, most recent first.
	ListRecent(ctx context.Context, scope string, limit int) ([]RunRecord, error)
	// ListChildren returns the runs spawned by a parent's `task` calls,
	// oldest first.
	ListChildren(ctx context.Context, scope, parentRunID string) ([]RunRecord, error)
}

// MessageTx manages persisted messages. (run_id, seq) is unique.
type MessageTx interface {
	// NextSeq returns the next message sequence for the run.
	NextSeq(ctx context.Context, scope, runID string) (int64, error)
	// Append inserts a message at the given seq.
	Append(ctx context.Context, rec *MessageRecord) error
	// AppendBlocks appends content blocks to an existing message (used to
	// fold steer input into a trailing tool_result message).
	AppendBlocks(ctx context.Context, scope, runID string, seq int64, blocks []schema.Block) error
	// List returns the run's messages in seq order.
	List(ctx context.Context, scope, runID string) ([]MessageRecord, error)
	// ListFrom returns the run's messages with seq >= from, in seq order
	// (the active context, or the tail, without reading the whole log).
	ListFrom(ctx context.Context, scope, runID string, from int64) ([]MessageRecord, error)
}

// InputTx manages steer/enqueue inputs. (scope, id) is unique.
type InputTx interface {
	// Insert deduplicates by (scope, id): an identical PayloadHash returns
	// the existing record with dup=true; a different hash fails with
	// schema.CodeStateConflict.
	Insert(ctx context.Context, rec *InputRecord) (existing *InputRecord, dup bool, err error)
	// Get loads an input; absent inputs yield schema.CodeNotFound.
	Get(ctx context.Context, scope, id string) (InputRecord, error)
	// UpdateStatus transitions status when the current status is in from;
	// otherwise it fails with schema.CodeStateConflict.
	UpdateStatus(ctx context.Context, scope, id string, from []string, to string) (InputRecord, error)
	// AcceptedSteer lists accepted-but-unapplied steer inputs for a run,
	// oldest first.
	AcceptedSteer(ctx context.Context, scope, runID string) ([]InputRecord, error)
	// OldestQueuedEnqueue returns the task's oldest queued enqueue.
	OldestQueuedEnqueue(ctx context.Context, scope, taskID string) (InputRecord, bool, error)
	// NextQueueSeq allocates the next enqueue queue sequence for a task.
	NextQueueSeq(ctx context.Context, scope, taskID string) (int64, error)
}

// CallTx manages tool calls. call_id is unique.
type CallTx interface {
	// Insert records a proposed call.
	Insert(ctx context.Context, rec *CallRecord) error
	// Get loads a call; absent calls yield schema.CodeNotFound.
	Get(ctx context.Context, scope, callID string) (CallRecord, error)
	// Update writes the record identified by call_id (status, attempt,
	// result, note, input and args hash — input changes only when a
	// reviewer edits the arguments of a pending approval).
	Update(ctx context.Context, rec *CallRecord) error
	// SaveResult persists a call outcome for the given attempt. If the
	// attempt was already consumed (the record moved past it or already
	// carries a result for it), the call is a no-op returning dup=true —
	// duplicate deliveries are idempotent.
	SaveResult(ctx context.Context, scope, callID string, attempt int, res *tool.Result, status, note string) (dup bool, err error)
	// ListByRun returns the run's calls ordered by turn and idx.
	ListByRun(ctx context.Context, scope, runID string) ([]CallRecord, error)
	// Exists reports whether call_id is already taken — scope-agnostic,
	// matching the globally unique key.
	Exists(ctx context.Context, callID string) (bool, error)
}

// ApprovalTx manages approvals. call_id is unique.
type ApprovalTx interface {
	// Create records a pending approval.
	Create(ctx context.Context, rec *ApprovalRecord) error
	// Get loads an approval; absent approvals yield schema.CodeNotFound.
	Get(ctx context.Context, scope, callID string) (ApprovalRecord, error)
	// Decide CAS-updates a pending approval when its version matches
	// expectedVersion; otherwise schema.CodeStateConflict. Only one
	// concurrent decider succeeds. decidedAt stamps DecidedAt.
	Decide(ctx context.Context, scope, callID, decision, actor string, expectedVersion int64, decidedAt time.Time) (ApprovalRecord, error)
	// PendingForRun lists pending approvals for a run.
	PendingForRun(ctx context.Context, scope, runID string) ([]ApprovalRecord, error)
	// ListExpired lists pending approvals whose ExpiresAt passed before
	// now; an empty scope spans all scopes.
	ListExpired(ctx context.Context, scope string, now time.Time) ([]ApprovalRecord, error)
}

// EventTx manages the per-run event log. (run_id, seq) is unique and seq
// is assigned inside the transaction.
type EventTx interface {
	// Append assigns the next per-run seq and returns it.
	Append(ctx context.Context, ev *schema.Event) (seq int64, err error)
	// List reads persisted events in seq order.
	List(ctx context.Context, q EventQuery) ([]schema.Event, error)
}

// RequestTx manages idempotency keys. (scope, route, key) is unique.
type RequestTx interface {
	// Check returns the record for key, if present.
	Check(ctx context.Context, scope, route, key string) (RequestRecord, bool, error)
	// Put inserts a new request key.
	Put(ctx context.Context, rec *RequestRecord) error
}

// BlobRefTx tracks which runs produced which blob refs so read_blob can
// authorize access by task lineage.
type BlobRefTx interface {
	// Register records (scope, runID, ref); idempotent.
	Register(ctx context.Context, scope, runID, ref string) error
	// HasForTask reports whether ref was registered by any run that
	// shares runID's task within scope (continued runs on a task can
	// read each other's blobs).
	HasForTask(ctx context.Context, scope, runID, ref string) (bool, error)
}

// Resource kinds and statuses (leased external resources, e.g.
// background processes).
const (
	ResourceProcess = "process"

	ResourceRunning = "running"
	ResourceExited  = "exited"
	ResourceKilled  = "killed"
	ResourceLost    = "lost"
)

// ResourceRecord leases an external resource (a background process) to a
// run so it can be accounted and reclaimed on finalize/crash.
type ResourceRecord struct {
	Scope  string `json:"scope"`
	ID     string `json:"id"`
	RunID  string `json:"run_id"`
	TaskID string `json:"task_id"`
	Kind   string `json:"kind"` // "process"
	PID    int    `json:"pid"`
	PGID   int    `json:"pgid"`
	// StartedAtOS is the OS start time (`ps -o lstart=`) used to verify a
	// surviving pid is really ours before killing it on recovery.
	StartedAtOS string `json:"started_at_os"`
	Command     string `json:"command"`
	Status      string `json:"status"` // running | exited | killed | lost
	ExitCode    *int   `json:"exit_code,omitempty"`
	LogPath     string `json:"log_path"`
	// ReadOffset is the persisted bash_output read cursor (bytes).
	ReadOffset int64     `json:"read_offset"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// ResourceTx manages leased resources.
type ResourceTx interface {
	// Insert records a new lease; idempotent on (scope, id).
	Insert(ctx context.Context, rec *ResourceRecord) error
	// Get loads a lease; absent leases yield schema.CodeNotFound.
	Get(ctx context.Context, scope, id string) (ResourceRecord, error)
	// Update writes the record identified by (scope, id).
	Update(ctx context.Context, rec *ResourceRecord) error
	// ListByRun returns a run's leases filtered by status (empty = all).
	ListByRun(ctx context.Context, scope, runID string, status []string) ([]ResourceRecord, error)
	// ListByStatus returns leases filtered by status across a scope
	// ("" = all scopes); used by crash recovery.
	ListByStatus(ctx context.Context, scope string, status []string) ([]ResourceRecord, error)
}

// ManifestRecord describes the context sent to the model for one call.
type ManifestRecord struct {
	Scope             string
	RunID             string
	Turn              int
	Kind              string // "model" or "compact"
	Model             string
	ContextStartSeq   int64
	LastSeq           int64
	MessageCount      int
	EstTokens         int64
	ActualInputTokens int64
	KeptUserTexts     int
	DroppedUserTexts  int
	StrategyVersion   string
	CreatedAt         time.Time
}

// ManifestTx persists per-call context manifests.
type ManifestTx interface {
	// Insert records a manifest; idempotent on (run, turn, kind).
	Insert(ctx context.Context, rec *ManifestRecord) error
	// ListByRun returns manifests in turn order.
	ListByRun(ctx context.Context, scope, runID string) ([]ManifestRecord, error)
}

// Memory kinds stored in the memories table (project memory lives in the
// runtime store; user memory lives in a per-user file instead).
const (
	MemoryProject = "project"
	MemoryUser    = "user"
)

// MemoryRecord is one durable long-term memory entry.
type MemoryRecord struct {
	Scope   string `json:"scope"`
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Content string `json:"content"`
	// Source is the run_id that wrote the entry ("" when unknown).
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

// MemoryTx persists project memory entries. (scope, id) is unique.
type MemoryTx interface {
	// Insert records a new entry.
	Insert(ctx context.Context, rec *MemoryRecord) error
	// Get loads an entry; absent ids yield schema.CodeNotFound.
	Get(ctx context.Context, scope, id string) (MemoryRecord, error)
	// Delete removes an entry; absent ids yield schema.CodeNotFound.
	Delete(ctx context.Context, scope, id string) error
	// List returns entries of a kind ("" = all kinds), newest first.
	List(ctx context.Context, scope, kind string) ([]MemoryRecord, error)
}

// Evidence sources recorded on reconciliation audit rows.
const (
	SourceUserAsserted     = "user_asserted"
	SourceProviderObserved = "provider_observed"
	SourceExecutorObserved = "executor_observed"
)

// ReconciliationRecord is one audit entry for a human/agent resolution
// of an unknown-effect call.
type ReconciliationRecord struct {
	Scope  string `json:"scope"`
	CallID string `json:"call_id"`
	// Seq orders entries within one call (1-based).
	Seq    int64  `json:"seq"`
	Action string `json:"action"`
	Actor  string `json:"actor"`
	Note   string `json:"note"`
	// Source is the evidence class (user_asserted | provider_observed |
	// executor_observed).
	Source    string    `json:"source"`
	RequestID string    `json:"request_id"`
	CreatedAt time.Time `json:"created_at"`
}

// ReconciliationTx persists resolution audit rows. Rows are deduplicated
// on (scope, request_id): resubmitting a request id returns the original
// row without writing again.
type ReconciliationTx interface {
	// Dedupe inserts rec (assigning Seq = per-call MAX+1) unless
	// (scope, request_id) already exists. Returns the stored row and
	// whether it was newly inserted. RequestID must be non-empty.
	Dedupe(ctx context.Context, rec *ReconciliationRecord) (stored ReconciliationRecord, inserted bool, err error)
	// List returns a call's audit history in seq order.
	List(ctx context.Context, scope, callID string) ([]ReconciliationRecord, error)
}

// --- graph ------------------------------------------------------------------

// GraphCheckpointRecord is the durable snapshot of a graph run's
// state: folded state map, pending frontier and per-node visit counts.
// (scope, run_id) is unique; Checkpoint CAS-guards concurrent workers.
type GraphCheckpointRecord struct {
	Scope string `json:"scope"`
	RunID string `json:"run_id"`
	// Frontier holds pending node keys ("" branch = graph root).
	Frontier []string                   `json:"frontier"`
	State    map[string]json.RawMessage `json:"state"`
	Visits   map[string]int             `json:"visits"`
	// Checkpoint is a monotonically increasing CAS counter.
	Checkpoint int64     `json:"checkpoint"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Graph step statuses.
const (
	GraphStepRunning   = "running"
	GraphStepWaiting   = "waiting"
	GraphStepSucceeded = "succeeded"
	GraphStepFailed    = "failed"
	GraphStepCancelled = "cancelled"
)

// GraphStepRecord is one durable node execution. StepKey is unique per
// run: "<branch-prefix>/<node>#<iteration>" ("" branch prefix for the
// graph root). Seq orders steps for display.
type GraphStepRecord struct {
	Scope   string `json:"scope"`
	RunID   string `json:"run_id"`
	StepKey string `json:"step_key"`
	Node    string `json:"node"`
	Branch  string `json:"branch"`
	// Iteration is the node's visit ordinal within the branch.
	Iteration int    `json:"iteration"`
	Seq       int64  `json:"seq"`
	Status    string `json:"status"`
	// CallID links a tool node's tool-call record ("" for other kinds).
	CallID string `json:"call_id"`
	// ChildRunID links an agent node's child run.
	ChildRunID string          `json:"child_run_id"`
	Input      json.RawMessage `json:"input"`
	Output     json.RawMessage `json:"output"`
	// State is the graph state after the step committed (time travel,
	// design 21 T1); nil when not recorded (oversized states).
	State      json.RawMessage `json:"state,omitempty"`
	Error      string          `json:"error"`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

// GraphTx persists graph checkpoints and node steps.
type GraphTx interface {
	// PutCheckpoint inserts or replaces the checkpoint when its stored
	// Checkpoint equals expected; a mismatch fails with
	// schema.CodeStateConflict. expected=0 inserts (fails if present).
	// The stored row's Checkpoint is set to expected+1.
	PutCheckpoint(ctx context.Context, rec *GraphCheckpointRecord, expected int64) error
	// GetCheckpoint loads a run's checkpoint; absent runs yield
	// schema.CodeNotFound.
	GetCheckpoint(ctx context.Context, scope, runID string) (GraphCheckpointRecord, error)
	// InsertStep records a step (assigning Seq = per-run MAX+1).
	// (scope, run_id, step_key) is unique.
	InsertStep(ctx context.Context, rec *GraphStepRecord) error
	// UpdateStep writes status/output/error/resume for an existing step.
	UpdateStep(ctx context.Context, rec *GraphStepRecord) error
	// GetStep loads a step; absent keys yield schema.CodeNotFound.
	GetStep(ctx context.Context, scope, runID, stepKey string) (GraphStepRecord, error)
	// ListSteps returns a run's steps in seq order.
	ListSteps(ctx context.Context, scope, runID string) ([]GraphStepRecord, error)
}
