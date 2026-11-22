// Package checkpoint persists kernel graph threads: one Checkpoint per
// committed superstep plus the pending records of the step in flight, so a
// thread survives a crash and finished tasks are never run twice.
package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"
)

// Write is one update of a state channel (JSON value).
type Write struct {
	Channel string          `json:"channel"`
	Value   json.RawMessage `json:"value"`
}

// Task is one node execution scheduled for the next superstep. Writes is
// the private overlay of a Send (visible to that task only, never applied).
type Task struct {
	ID     string  `json:"id"`
	Node   string  `json:"node"`
	Writes []Write `json:"writes,omitempty"`
	// Deferred: a deferred node's task held back while other tasks are
	// pending (it does not run in this step; it carries to the next).
	Deferred bool `json:"deferred,omitempty"`
}

// Sources of a checkpoint.
const (
	SourceInput  = "input"
	SourceLoop   = "loop"
	SourceUpdate = "update"
)

// Checkpoint is the committed state of a thread after a superstep together
// with the tasks of the next one.
type Checkpoint struct {
	ThreadID  string                     `json:"thread_id"`
	ID        string                     `json:"id"`
	ParentID  string                     `json:"parent_id,omitempty"`
	Step      int                        `json:"step"`
	Source    string                     `json:"source"`
	Values    map[string]json.RawMessage `json:"values"`
	Next      []Task                     `json:"next,omitempty"`
	CreatedAt time.Time                  `json:"created_at"`
	// Delta encoding (written by the kernel, stored as is by savers):
	// with Base set, Values holds only the channels that changed since
	// checkpoint Base, Same names the unchanged ones and Appended the
	// list channels that only grew (the JSON array of the new items).
	// Base is the parent, or an earlier checkpoint for an anchor (the
	// kernel segments long chains). Depth counts the hops to a full
	// checkpoint.
	Base     string                     `json:"base,omitempty"`
	Depth    int                        `json:"depth,omitempty"`
	Same     []string                   `json:"same,omitempty"`
	Appended map[string]json.RawMessage `json:"appended,omitempty"`
}

// Record kinds.
const (
	// KindResult is a finished task's output (writes and routing).
	KindResult = "result"
	// KindInterrupt is a task (or, with an empty TaskID, a static
	// interrupt_before/after) waiting for a resume.
	KindInterrupt = "interrupt"
	// KindResume is a resume value for an interrupted task.
	KindResume = "resume"
	// KindResumeKeyed is the answer to a keyed pause (kernel.InterruptFor):
	// {key, value}.
	KindResumeKeyed = "resume_keyed"
	// KindStarted marks a task entering a non-idempotent side effect
	// (kernel.BeginEffect); without a later result or KindAbandoned the
	// outcome is unknown.
	KindStarted = "started"
	// KindAbandoned closes a KindStarted whose attempt failed knowingly.
	KindAbandoned = "abandoned"
	// KindReconcile is a human verdict on an unknown outcome.
	KindReconcile = "reconcile"
	// KindJournal records the result of one sub-step of a task
	// (kernel.Journal): {"key": ..., "value": ...}.
	KindJournal = "journal"
)

// Record is a pending write attached to a checkpoint: the outcome of one of
// its Next tasks, stored as soon as the task ends.
type Record struct {
	TaskID string          `json:"task_id"`
	Kind   string          `json:"kind"`
	Data   json.RawMessage `json:"data"`
}

// Saver stores checkpoints and their pending records. Implementations must
// be safe for concurrent use.
type Saver interface {
	// Put stores a new checkpoint; it becomes the thread's latest.
	Put(ctx context.Context, cp Checkpoint) error
	// Get returns a checkpoint (id "" = the latest) or ErrNotFound.
	Get(ctx context.Context, threadID, id string) (*Checkpoint, error)
	// List returns up to limit checkpoints (0 = all), newest first.
	List(ctx context.Context, threadID string, limit int) ([]Checkpoint, error)
	// PutRecord appends a pending record to a checkpoint.
	PutRecord(ctx context.Context, threadID, checkpointID string, r Record) error
	// Records returns a checkpoint's records in insertion order.
	Records(ctx context.Context, threadID, checkpointID string) ([]Record, error)
	// DeleteThread removes a thread's checkpoints and records.
	DeleteThread(ctx context.Context, threadID string) error
}

// ThreadLister is an optional Saver capability: the ids of the stored
// threads, most recently written first (debugging and inspection tools).
type ThreadLister interface {
	Threads(ctx context.Context, limit int) ([]string, error)
}

// ThreadRecorder is an optional Saver capability: every record of a
// thread in one read, by checkpoint id (each list in insertion order).
type ThreadRecorder interface {
	ThreadRecords(ctx context.Context, threadID string) (map[string][]Record, error)
}

// AllRecords returns every record of a thread by checkpoint id: one read
// with a ThreadRecorder, else one Records call per listed checkpoint.
func AllRecords(ctx context.Context, s Saver, threadID string) (map[string][]Record, error) {
	if tr, ok := s.(ThreadRecorder); ok {
		return tr.ThreadRecords(ctx, threadID)
	}
	cps, err := s.List(ctx, threadID, 0)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]Record, len(cps))
	for _, cp := range cps {
		recs, err := s.Records(ctx, threadID, cp.ID)
		if err != nil {
			return nil, err
		}
		if len(recs) > 0 {
			out[cp.ID] = recs
		}
	}
	return out, nil
}

// Pruner is an optional Saver capability: it deletes some of a thread's
// checkpoints with their records (kernel Runnable.Prune keeps the ones
// later checkpoints are encoded against).
type Pruner interface {
	DeleteCheckpoints(ctx context.Context, threadID string, ids []string) error
}

// Committer is an optional Saver capability: it stores a record and runs
// hooks in the same transaction (kernel.OnCommit — a node's domain writes
// commit atomically with its outcome). Each hook is a
// func(context.Context, T) error for the saver's transaction type T; a
// hook of another type must fail the commit.
type Committer interface {
	PutRecordWith(ctx context.Context, threadID, checkpointID string, r Record, hooks []any) error
}

// StepCommitter is an optional Saver capability: several steps — each a
// result record of a checkpoint (with its OnCommit hooks) and/or the next
// checkpoint — stored in one transaction, in order. The kernel stores a
// one-task step's result with the checkpoint it produces, and steps that
// changed nothing together with the next step that does. A crash before
// it leaves none of them, so those tasks run again, as after a crash
// before their results were recorded.
type StepCommitter interface {
	PutSteps(ctx context.Context, steps []StepWrite) error
}

// StepWrite is one step of StepCommitter.PutSteps.
type StepWrite struct {
	ThreadID     string
	CheckpointID string      // the checkpoint Record belongs to
	Record       *Record     // nil: none
	Hooks        []any       // OnCommit hooks, run after Record
	Next         *Checkpoint // nil: none
}

// Locker is an optional Saver capability: a thread lock that holds across
// every process sharing the saver's storage (without it the kernel
// serializes a thread only within one Runnable). LockThread takes the
// lock — waiting for it, or failing at once with ErrThreadBusy when wait
// is false — and returns a context derived from ctx that is cancelled
// (cause ErrLeaseLost) if the lock is lost, plus the unlock. A saver that
// locks must refuse writes for a thread whose lock it lost.
type Locker interface {
	LockThread(ctx context.Context, threadID string, wait bool) (context.Context, func(), error)
}

var (
	// ErrNotFound reports a missing thread or checkpoint.
	ErrNotFound = errors.New("checkpoint: not found")
	// ErrThreadBusy reports a thread another invocation is running.
	ErrThreadBusy = errors.New("checkpoint: thread is busy")
	// ErrLeaseLost reports a thread lock taken over while held (a lease
	// that could not be renewed in time); the holder's writes are refused.
	ErrLeaseLost = errors.New("checkpoint: thread lock lost")
)

// Memory is an in-process Saver (tests, ephemeral threads).
type Memory struct {
	mu      sync.Mutex
	threads map[string][]Checkpoint
	records map[string][]Record // thread + "\x00" + checkpoint
}

// NewMemory returns an empty in-process saver.
func NewMemory() *Memory {
	return &Memory{threads: map[string][]Checkpoint{}, records: map[string][]Record{}}
}

func (m *Memory) Put(_ context.Context, cp Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.threads[cp.ThreadID] = append(m.threads[cp.ThreadID], clone(cp))
	return nil
}

func (m *Memory) Get(_ context.Context, threadID, id string) (*Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cps := m.threads[threadID]
	for i := len(cps) - 1; i >= 0; i-- {
		if id == "" || cps[i].ID == id {
			cp := clone(cps[i])
			return &cp, nil
		}
	}
	return nil, ErrNotFound
}

func (m *Memory) List(_ context.Context, threadID string, limit int) ([]Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cps := m.threads[threadID]
	var out []Checkpoint
	for i := len(cps) - 1; i >= 0 && (limit <= 0 || len(out) < limit); i-- {
		out = append(out, clone(cps[i]))
	}
	return out, nil
}

func (m *Memory) PutRecord(_ context.Context, threadID, checkpointID string, r Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := threadID + "\x00" + checkpointID
	r.Data = append(json.RawMessage(nil), r.Data...)
	m.records[k] = append(m.records[k], r)
	return nil
}

func (m *Memory) Records(_ context.Context, threadID, checkpointID string) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Record(nil), m.records[threadID+"\x00"+checkpointID]...), nil
}

// ThreadRecords implements ThreadRecorder.
func (m *Memory) ThreadRecords(_ context.Context, threadID string) (map[string][]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string][]Record{}
	for _, cp := range m.threads[threadID] {
		if recs := m.records[threadID+"\x00"+cp.ID]; len(recs) > 0 {
			out[cp.ID] = append([]Record(nil), recs...)
		}
	}
	return out, nil
}

func (m *Memory) DeleteThread(_ context.Context, threadID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, cp := range m.threads[threadID] {
		delete(m.records, threadID+"\x00"+cp.ID)
	}
	delete(m.threads, threadID)
	return nil
}

// Threads implements ThreadLister (Memory keeps no write times: sorted by id).
func (m *Memory) Threads(_ context.Context, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.threads))
	for id := range m.threads {
		out = append(out, id)
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// DeleteCheckpoints implements Pruner.
func (m *Memory) DeleteCheckpoints(_ context.Context, threadID string, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	drop := map[string]bool{}
	for _, id := range ids {
		drop[id] = true
		delete(m.records, threadID+"\x00"+id)
	}
	cps := m.threads[threadID][:0:0]
	for _, cp := range m.threads[threadID] {
		if !drop[cp.ID] {
			cps = append(cps, cp)
		}
	}
	m.threads[threadID] = cps
	return nil
}

// clone copies cp so the caller and the store share nothing (a
// structural copy: a JSON round trip of every value was the costliest part
// of a long in-memory thread).
func clone(cp Checkpoint) Checkpoint {
	out := cp
	out.Values = cloneRaw(cp.Values)
	out.Appended = cloneRaw(cp.Appended)
	out.Same = slices.Clone(cp.Same)
	if cp.Next != nil {
		out.Next = make([]Task, len(cp.Next))
		for i, t := range cp.Next {
			t.Writes = slices.Clone(t.Writes)
			for j := range t.Writes {
				t.Writes[j].Value = slices.Clone(t.Writes[j].Value)
			}
			out.Next[i] = t
		}
	}
	return out
}

func cloneRaw(m map[string]json.RawMessage) map[string]json.RawMessage {
	if m == nil {
		return nil
	}
	out := make(map[string]json.RawMessage, len(m))
	for k, v := range m {
		out[k] = slices.Clone(v)
	}
	return out
}
