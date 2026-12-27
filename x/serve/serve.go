// Package serve is the open server kernel for threads3 agents: an agent
// registry, a runner over a queue, and REST/SSE protocol adapters.
package serve

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/jsonnum"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Agent is the agent surface the server runs. *agent.Agent and
// *deep.Agent satisfy it.
type Agent interface {
	Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error)
	Stream(ctx context.Context, thread string, in agent.Input) iter.Seq2[agent.Event, error]
	StreamFrom(ctx context.Context, thread string, in agent.Input, from int64) iter.Seq2[agent.Event, error]
	Resume(ctx context.Context, thread string, answers map[string]any) (*agent.Result, error)
	ResumeStream(ctx context.Context, thread string, answers map[string]any) iter.Seq2[agent.Event, error]
	ResumeStreamFrom(ctx context.Context, thread string, answers map[string]any, from int64) iter.Seq2[agent.Event, error]
	Reconcile(ctx context.Context, thread, key string, v durable.Verdict) (*agent.Result, error)
	Steer(ctx context.Context, thread string, msgs ...schema.Message) error
}

// AgentFactory builds or returns the named agent. Factories may cache
// agents; they must be safe for concurrent use.
type AgentFactory func(context.Context) (Agent, error)

// AgentInfo is the catalog metadata for one registered agent. Factories
// are intentionally not probed for availability: building an agent can open
// external resources, so protocol adapters report registration metadata.
type AgentInfo struct {
	Name         string   `json:"name"`
	Description  string   `json:"description,omitempty"`
	Version      string   `json:"version,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	// Placement is the opaque UTF-8 placement constraint (without NUL) copied to queued tasks for
	// this agent. Empty means the agent has no placement constraint. Durable
	// queues use it to keep workspace- or host-bound work off workers that do
	// not advertise the same placement. It is operational routing metadata,
	// not a security sandbox, and is intentionally omitted from public catalog
	// JSON so remote clients do not learn worker topology by default.
	Placement string `json:"-"`
	// Remote marks a catalog entry admitted by this control plane but
	// intentionally not constructible in this process. Remote entries must carry
	// a non-empty placement so queue rows stay bound to the worker domain that
	// can really construct them; Factory deliberately hides them from local
	// workers. The flag is operational routing metadata and is not serialized.
	Remote bool `json:"-"`
	// Diagnostics is optional debug metadata. It is never serialized or
	// probed through the factory because building an agent can open resources.
	Diagnostics *AgentDiagnostics `json:"-"`
}

// AgentDiagnostics exposes live host metadata to the opt-in dev surface.
type AgentDiagnostics struct {
	Extensions func() (ext.Snapshot, bool)
}

// DiagnosticsFor returns dev diagnostics for an already-built agent that
// exposes them (deep agents built with deep.WithExtensions do).
func DiagnosticsFor(a Agent) *AgentDiagnostics {
	if x, ok := a.(interface{ DevExtensions() (ext.Snapshot, bool) }); ok {
		return &AgentDiagnostics{Extensions: x.DevExtensions}
	}
	return nil
}

type registeredAgent struct {
	info    AgentInfo
	factory AgentFactory
}

// Registry is the server's agent directory.
type Registry struct {
	mu sync.RWMutex
	m  map[string]registeredAgent
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{m: map[string]registeredAgent{}} }

// Register adds or replaces a named agent factory.
func (r *Registry) Register(name string, f AgentFactory) {
	r.RegisterInfo(AgentInfo{Name: name}, f)
}

// RegisterInfo adds or replaces an agent factory with catalog metadata.
func (r *Registry) RegisterInfo(info AgentInfo, f AgentFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]registeredAgent{}
	}
	// Remote is a registry-lifecycle invariant rather than ordinary catalog
	// metadata: only RegisterRemote may create a non-constructible entry. This
	// prevents an accidentally nil factory in a normal registration from being
	// reinterpreted as deliberate distributed assignment.
	info.Remote = false
	info.Capabilities = append([]string(nil), info.Capabilities...)
	r.m[info.Name] = registeredAgent{info: info, factory: f}
}

// RegisterRemote adds or replaces an explicitly remote agent admission entry.
// The entry lets a control plane bind placement and validate the agent name at
// queue admission without giving local workers a factory. Placement is required
// because an unconstrained remote-only row could otherwise be leased by every
// worker in a mixed pool even though none of them can construct it. A normal
// local registration is never downgraded implicitly; the host must remove or
// replace that registration through its own lifecycle rather than hiding an
// operator configuration conflict.
func (r *Registry) RegisterRemote(info AgentInfo) error {
	if info.Name == "" {
		return errors.New("serve: remote agent name is required")
	}
	if info.Placement == "" {
		return fmt.Errorf("serve: remote agent %q requires a placement", info.Name)
	}
	if err := validatePlacementKey(info.Placement); err != nil {
		return err
	}
	if info.Diagnostics != nil {
		return fmt.Errorf("serve: remote agent %q cannot expose local diagnostics", info.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]registeredAgent{}
	}
	if existing, ok := r.m[info.Name]; ok && !existing.info.Remote {
		return fmt.Errorf("serve: remote agent %q conflicts with a local registration", info.Name)
	}
	info.Remote = true
	info.Capabilities = append([]string(nil), info.Capabilities...)
	r.m[info.Name] = registeredAgent{info: info}
	return nil
}

// UnregisterRemote removes an explicitly remote admission entry without
// touching a same-name local registration. It exists for control planes whose
// discovery evidence later becomes contradictory (for example incompatible
// placements for one agent): revocation must fail admission closed while any
// rows already admitted continue to carry their original durable placement.
// Missing heartbeats alone should not normally trigger removal because worker
// restart is ordinary durable-queue operation.
func (r *Registry) UnregisterRemote(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	registered, ok := r.m[name]
	if !ok || !registered.info.Remote {
		return false
	}
	delete(r.m, name)
	return true
}

// Factory returns the named factory. Explicitly remote registrations are
// admission metadata only and deliberately report no factory; workers use that
// absence to release rows they cannot construct rather than invoking a local
// placeholder or treating shared work as executable everywhere.
func (r *Registry) Factory(name string) (AgentFactory, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.m[name]
	if !ok || a.info.Remote {
		return nil, false
	}
	return a.factory, true
}

func (r *Registry) registration(name string) (registeredAgent, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.m[name]
	return a, ok
}

// Agents returns the registered names in lexicographic order.
func (r *Registry) Agents() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.m))
	for name := range r.m {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// Catalog returns registered agent metadata in lexicographic order.
func (r *Registry) Catalog() []AgentInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.m))
	for name := range r.m {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]AgentInfo, 0, len(names))
	for _, name := range names {
		info := r.m[name].info
		info.Capabilities = append([]string(nil), info.Capabilities...)
		out = append(out, info)
	}
	return out
}

// Task is one queued unit of work.
type Task struct {
	ID            string
	Agent         string
	Thread        string
	Tenant        string
	User          string
	QuotaAdmitted bool
	// Placement is the opaque UTF-8 worker-placement constraint (without NUL) durable queues use
	// when leasing this task. Empty means unconstrained. Enqueue helpers copy
	// it from the registered agent at admission so later registry changes do
	// not rewrite work that was already accepted.
	Placement string
	Input     agent.Input
	// ResumeAnswers, when non-nil, makes this task a durable resume rather
	// than a new input invocation. An empty non-nil map is a continuation-only
	// task; it is distinct from nil so SQL queue round trips preserve that
	// intent. Delivery remains at-least-once: exact duplicate answer retries
	// are filtered by durable.Resume before the workflow continuation runs.
	ResumeAnswers map[string]any
	// Reconcile, when non-nil, makes this task an outcome-unknown verdict write
	// plus workflow continuation. The verdict is stored in serializable wire form
	// because durable queue rows must survive process restarts without rounding
	// or reinterpretation. Delivery remains at-least-once: exact duplicate
	// verdict retries are filtered by durable.Reconcile before continuation.
	// Reconcile is mutually exclusive with input and resume task shapes.
	Reconcile *ReconcileInput
}

// ReconcileInput is the serializable queue form of one outcome-unknown
// operator decision. It intentionally mirrors the REST verdict shape rather
// than durable.Verdict: Result stays raw JSON so large integers and exact
// middleware entry payloads survive a durable queue round trip without a
// float64 or type-erasure conversion.
type ReconcileInput struct {
	Key     string           `json:"key"`
	Verdict ReconcileVerdict `json:"verdict"`
}

// ReconcileVerdict is the service-wire form of durable.Verdict. Applied true
// means the operator verified that the effect took place; false means it may
// be rerun. Result optionally carries the externally observed tool outcome.
type ReconcileVerdict struct {
	Applied bool            `json:"applied"`
	Result  json.RawMessage `json:"result,omitempty"`
	Note    string          `json:"note,omitempty"`
	// WriteID optionally names one logical verdict write across client retries.
	// When empty, queued execution uses the run ID so redelivery of that queue
	// row is still idempotent. A conflicting payload with the same write ID is
	// rejected rather than replacing the immutable audit verdict.
	WriteID string `json:"write_id,omitempty"`
	// EffectID identifies the exact started-effect entry whose unknown outcome
	// is being answered. Queue admission fills it from the authoritative thread
	// when omitted and rejects a stale explicit value, so a delayed verdict
	// cannot decide a newer rerun of the same effect key.
	EffectID string `json:"effect_id,omitempty"`
}

// Lease is one checked-out task. Done acknowledges terminal processing;
// crashing without Done lets the lease expire and the task be retried.
type Lease interface {
	Task() Task
	Renew(context.Context) error
	// RenewInterval is zero when leases need no renewal.
	RenewInterval() time.Duration
	Done(context.Context) error
}

// ReleasingLease can return a leased task to its durable queue without a
// terminal acknowledgement. Distributed workers use this when the row is valid
// but this process cannot currently construct its agent (for example a worker
// leased newly admitted work before its host-specific registration scan caught
// up). Release is ownership-checked just like Renew and Done: losing the lease
// must report ErrQueueLeaseLost rather than resurrecting cancelled or stolen
// work. Implementations may make the row visible immediately or after a short
// retry backoff, but they must not treat release as successful execution.
type ReleasingLease interface {
	Lease
	Release(context.Context) error
}

// Queue accepts runner work. MemoryQueue is the phase-2 core default;
// durable SQL queues are protocol-independent extensions.
type Queue interface {
	Enqueue(ctx context.Context, t Task) error
	// Dequeue blocks until a task is leased, the context ends, or the queue closes.
	Dequeue(ctx context.Context) (Lease, error)
	Close() error
}

// ResumeListingQueue optionally reports the top-level answer keys in queued
// or leased background resumes for one thread. A key means the answer was
// submitted, not that a worker applied it. Never return answer values. The
// projection is advisory and cannot be used as an admission lock.
type ResumeListingQueue interface {
	Queue
	QueuedAnswerKeys(ctx context.Context, thread string) ([]string, error)
}

// CancelingQueue can remove a task before cancellation is observed by a
// worker. Durable queues implement it so cancellation survives restarts;
// it is idempotent and may remove an already leased task.
type CancelingQueue interface {
	Queue
	CancelTask(ctx context.Context, id string) error
}

// RunRecordingQueue exposes run states shared across worker processes.
// Implementations must make accepted work visible as queued when Enqueue
// commits, then keep the row current as it is leased and terminalized. The
// service deliberately does not maintain a second never-executed local copy
// for distributed admission; relying on one shared row is what prevents stale
// placeholders after another worker completes the run.
type RunRecordingQueue interface {
	Queue
	Run(ctx context.Context, id string) (*Run, error)
}

// RunListingQueue exposes the operational run rows belonging to one thread.
// It embeds RunRecordingQueue because list-only discovery is not useful after
// a restart unless the same queue can resolve the row selected by a client.
// Rows are operational state, not durable workflow history: implementations
// may bound or prune them independently of the thread log.
type RunListingQueue interface {
	RunRecordingQueue
	Runs(ctx context.Context, thread string) ([]RunSummary, error)
}

// RunAgentListingQueue exposes the operational run rows belonging to one
// workspace/agent across every thread. Hosts need this wider projection when
// a destructive workspace operation must first rule out queued queue-first
// work whose thread log does not exist yet. Active rows must not be hidden by
// terminal retention limits; rows remain operational state rather than durable
// workflow history.
type RunAgentListingQueue interface {
	RunRecordingQueue
	RunsForAgent(ctx context.Context, agentName string) ([]RunSummary, error)
}

var (
	// ErrQueueFull reports a bounded queue without room for another task.
	ErrQueueFull = errors.New("serve: queue full")
	// ErrQueueClosed reports work submitted after queue shutdown.
	ErrQueueClosed = errors.New("serve: queue closed")
)

// MemoryQueue is an in-process FIFO queue.
type MemoryQueue struct {
	mu       sync.Mutex
	ch       chan Task
	closed   chan struct{}
	isClosed bool
}

// NewMemoryQueue returns a queue with the given buffer size.
func NewMemoryQueue(size int) *MemoryQueue {
	if size <= 0 {
		size = 64
	}
	return &MemoryQueue{ch: make(chan Task, size), closed: make(chan struct{})}
}

// Enqueue adds t unless the queue is closed or full.
func (q *MemoryQueue) Enqueue(ctx context.Context, t Task) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.isClosed {
		return ErrQueueClosed
	}
	if len(q.ch) == cap(q.ch) {
		return ErrQueueFull
	}
	q.ch <- t
	return nil
}

// Close closes the queue.
func (q *MemoryQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.isClosed {
		q.isClosed = true
		close(q.closed)
	}
	return nil
}

// Dequeue leases the next task.
func (q *MemoryQueue) Dequeue(ctx context.Context) (Lease, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case t := <-q.ch:
		return memoryLease{task: t}, nil
	case <-q.closed:
		return nil, ErrQueueClosed
	}
}

type memoryLease struct{ task Task }

func (l memoryLease) Task() Task                   { return l.task }
func (l memoryLease) Renew(context.Context) error  { return nil }
func (l memoryLease) RenewInterval() time.Duration { return 0 }
func (l memoryLease) Done(context.Context) error   { return nil }

// Config configures a Server.
type SDKConfig struct {
	// OpenModel builds the model selected by an SDK client. It is injected by
	// the embedding host so x/serve stays independent of provider integrations.
	OpenModel func(ctx context.Context, spec string) (model.Model, error)
	// Instructions is the default system prompt of SDK-created agents.
	Instructions string
}

type Config struct {
	Agents *Registry
	// SDK enables dynamically created JSON-RPC SDK agents and host-defined
	// reverse tools. Nil OpenModel keeps the extension disabled.
	SDK SDKConfig
	// Surfaces restricts optional protocol surfaces. Nil keeps every non-debug surface enabled; the dev surface is always opt-in.
	Surfaces []Surface
	// DevWrite enables write operations on the /v1/dev debugging API.
	DevWrite bool
	Store    log.Store
	// ThreadMetadata optionally adds host binding metadata whenever a protocol
	// adapter creates a thread. It runs after caller authentication and agent
	// validation but before the store write; returning an error rejects the
	// creation. Workspace-bound agents use this hook to pin the thread to the
	// workspace that may execute it. The agent key is reserved and always
	// overwritten with agentName. threadID can be empty when the store will
	// generate the ID, so hooks that need a stable external binding should
	// require or supply explicit IDs at their own API boundary.
	ThreadMetadata func(ctx context.Context, agentName, threadID string) (map[string]string, error)
	Queue          Queue
	Auth           Authenticator
	Quota          QuotaPolicy
	Triggers       []Trigger
	Webhooks       []WebhookTrigger
	// Workers is the number of embedded queue consumers started by New. A
	// non-positive value selects the historical default of four workers so an
	// omitted field keeps single-process deployments self-sufficient. Set
	// DisableWorkers when zero consumers are intentional instead.
	Workers int
	// DisableWorkers explicitly makes this server a control-plane-only
	// instance: it may authenticate requests, validate admission, write
	// threads, and enqueue work, but it starts no embedded goroutine that
	// dequeues or executes that work. This distinction cannot be represented
	// by Workers == 0 because zero is also the value of an omitted field and
	// must retain its historical default. DisableWorkers is therefore an
	// explicit opt-in for distributed deployments whose execution lives in
	// separate worker processes sharing the same durable queue. Admission is
	// intentionally unchanged: EnqueueRun and EnqueueResume still accept and
	// persist work for those workers, direct streaming invocations still run
	// in their request context, and synchronous non-streaming requests wait
	// until some worker terminalizes the run. Queue must be explicit in this
	// mode: an omitted queue would be a private memory queue no external worker
	// or embedding host could drain, making every accepted background run
	// permanently stranded. Setting both DisableWorkers and a non-zero Workers
	// value is rejected as contradictory configuration.
	DisableWorkers bool
	// WorkerAssignmentAdmission extends durable worker-assignment authority
	// from remote-only admissions to placement-bearing local agents. It is an
	// explicit opt-in because legacy embedded deployments may deliberately
	// allow a local factory to win same-name discovery conflicts; distributed
	// coding hosts need the stronger invariant that migration holds, revoked
	// tombstones and first-placement authority apply to every queued admission.
	// The queue must implement run recording plus atomic assignment admission;
	// agents with an empty placement remain explicitly unconstrained.
	WorkerAssignmentAdmission bool
	// MaxRuns bounds completed run states retained for polling (default 1024).
	MaxRuns int
}

// Server is the protocol-independent service kernel plus REST adapter.
type Server struct {
	cfg        Config
	wg         sync.WaitGroup
	mu         sync.Mutex
	sdkClosers []io.Closer
	runs       map[string]*runState
	order      []string
	closing    bool
	closeOnce  sync.Once
	closed     chan struct{}
	trigCancel context.CancelFunc
}

type runState struct {
	id       string
	task     Task
	quota    QuotaLease
	status   string
	result   *agent.Result
	err      string
	done     chan struct{}
	active   int
	cancels  []context.CancelFunc
	shutdown bool
	// cancelMu serializes operator cancellation with this run's terminal queue
	// acknowledgement. That per-run ordering is what makes cancellation
	// commit-or-terminalize behavior independent of goroutine scheduling without
	// blocking unrelated runs behind the server-wide mutex.
	cancelMu sync.Mutex
	// cancelRequested records an operator cancellation observed by this process
	// while the run was active. It is deliberately separate from shutdown: a
	// model or transport adapter can surface cancellation as an EOF/protocol
	// error rather than context.Canceled, and that concrete error must not
	// rewrite an accepted cancellation into a failed run. Close does not set
	// this flag because distributed shutdown leaves queued work recoverable.
	// Access it only while cancelMu is held.
	cancelRequested bool
}

// New constructs a server. Store defaults to an in-memory log store;
// Queue defaults to MemoryQueue.
func New(cfg Config) (*Server, error) {
	if cfg.Agents == nil {
		cfg.Agents = NewRegistry()
	}
	if cfg.Store == nil {
		cfg.Store = log.NewMemory()
	}
	queueProvided := cfg.Queue != nil
	if cfg.Queue == nil {
		cfg.Queue = NewMemoryQueue(64)
	}
	if cfg.DisableWorkers {
		if cfg.Workers != 0 {
			return nil, errors.New("serve: Workers conflicts with DisableWorkers")
		}
		if !queueProvided {
			return nil, errors.New("serve: DisableWorkers requires an explicit shared or host-managed Queue")
		}
	} else if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.WorkerAssignmentAdmission {
		if _, ok := cfg.Queue.(RunRecordingQueue); !ok {
			return nil, errors.New("serve: WorkerAssignmentAdmission requires a run-recording queue")
		}
		if _, ok := cfg.Queue.(workerAssignmentReadQueue); !ok {
			return nil, errors.New("serve: WorkerAssignmentAdmission requires worker assignment reads")
		}
		if _, ok := cfg.Queue.(workerAssignmentEnqueueQueue); !ok {
			return nil, errors.New("serve: WorkerAssignmentAdmission requires atomic worker assignment admission")
		}
	}
	if cfg.MaxRuns <= 0 {
		cfg.MaxRuns = 1024
	}
	s := &Server{cfg: cfg, runs: map[string]*runState{}, closed: make(chan struct{})}
	for _, tr := range cfg.Triggers {
		if v, ok := tr.(interface{ Validate() error }); ok {
			if err := v.Validate(); err != nil {
				return nil, err
			}
		}
	}
	if len(cfg.Triggers) != 0 {
		ctx, cancel := context.WithCancel(context.Background())
		s.trigCancel = cancel
		for _, tr := range cfg.Triggers {
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				_ = tr.Start(ctx, s)
			}()
		}
	}
	for range cfg.Workers {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.worker()
		}()
	}
	return s, nil
}

func (s *Server) agent(ctx context.Context, name string) (Agent, error) {
	f, ok := s.cfg.Agents.Factory(name)
	if !ok {
		return nil, errNotFound("agent")
	}
	a, err := f(ctx)
	if err != nil {
		return nil, err
	}
	return a, nil
}

// createThread centralizes thread-header construction for every protocol
// adapter. Adapter metadata describes the protocol binding (for example an
// ACP working directory); host metadata describes the service binding (for
// example the workspace a coding agent may use). Host metadata wins key
// collisions because it can carry security-sensitive bindings, and neither
// source may override the registered agent name because run admission relies
// on that key to keep one thread attached to one agent.
type workerAssignmentReadQueue interface {
	WorkerAssignment(context.Context, string) (SQLWorkerAssignment, error)
}

type workerAssignmentEnqueueQueue interface {
	EnqueueWithWorkerAssignment(context.Context, Task) error
}

func (s *Server) validateAssignmentQueueRoute(ctx context.Context, info AgentInfo) error {
	assignmentAdmission := info.Remote || (s.cfg.WorkerAssignmentAdmission && info.Placement != "")
	if !assignmentAdmission {
		return nil
	}
	if _, shared := s.cfg.Queue.(RunRecordingQueue); !shared {
		// Remote catalog entries are meaningful only when another process can see
		// the accepted row. Check this before either thread creation or queue
		// admission mutates state: otherwise the first rejected run would still
		// leave an empty thread, while a direct queue-first submission could be
		// terminalized by an embedded worker that deliberately has no factory.
		return errConflict("remote agent requires a shared run-recording queue")
	}
	if assignments, ok := s.cfg.Queue.(workerAssignmentReadQueue); ok {
		// Thread creation must not create first-use routing authority: metadata
		// validation or thread-store insertion can still reject it, and an
		// orphaned assignment would otherwise pin one worker placement without
		// any accepted work. This is only a fail-fast check for authority that
		// already exists; run admission revalidates and creates it atomically
		// with queue publication below.
		current, err := assignments.WorkerAssignment(ctx, info.Name)
		if errors.Is(err, ErrWorkerAssignmentNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.State == SQLWorkerAssignmentRevoked {
			return fmt.Errorf("%w: %s remains retired", ErrWorkerAssignmentRevoked, info.Name)
		}
		if current.State == SQLWorkerAssignmentMigrating {
			return fmt.Errorf("%w: %s", ErrWorkerAssignmentMigrating, info.Name)
		}
		if current.Placement != info.Placement {
			return fmt.Errorf("%w: %s is assigned to a different placement", ErrWorkerAssignmentConflict, info.Name)
		}
	}
	return nil
}

func (s *Server) createThread(ctx context.Context, agentName, threadID string, adapterMeta map[string]string) (log.Handle, error) {
	if registration, ok := s.cfg.Agents.registration(agentName); ok {
		if err := s.validateAssignmentQueueRoute(ctx, registration.info); err != nil {
			return nil, err
		}
	}
	meta := map[string]string{}
	for key, value := range adapterMeta {
		meta[key] = value
	}
	if s.cfg.ThreadMetadata != nil {
		hostMeta, err := s.cfg.ThreadMetadata(ctx, agentName, threadID)
		if err != nil {
			return nil, err
		}
		for key, value := range hostMeta {
			meta[key] = value
		}
	}
	meta["agent"] = agentName
	return s.cfg.Store.Create(ctx, log.Header{ID: threadID, Meta: meta})
}

func (s *Server) worker() {
	for {
		lease, err := s.cfg.Queue.Dequeue(context.Background())
		if err != nil {
			return
		}
		s.execute(lease)
	}
}

func terminalRun(status string) bool {
	return status == "done" || status == "paused" || status == "outcome_unknown" || status == "failed" || status == "cancelled"
}

func (s *Server) pruneRunsLocked() {
	if len(s.order) <= s.cfg.MaxRuns {
		return
	}
	keep := s.order[:0]
	excess := len(s.order) - s.cfg.MaxRuns
	for _, runID := range s.order {
		r := s.runs[runID]
		if r == nil {
			continue
		}
		if terminalRun(r.status) && excess > 0 {
			delete(s.runs, runID)
			excess--
			continue
		}
		keep = append(keep, runID)
	}
	s.order = keep
}

func doneLease(lease Lease, run *Run) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if run != nil {
		if l, ok := lease.(interface {
			DoneRun(context.Context, *Run) error
		}); ok {
			return l.DoneRun(ctx, run)
		}
	}
	return lease.Done(ctx)
}

func renewLease(lease Lease) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return lease.Renew(ctx)
}

func releaseLease(lease ReleasingLease) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return lease.Release(ctx)
}

func (s *Server) admitQuota(ctx context.Context, tenant, agentName, thread string) (QuotaLease, error) {
	if s.cfg.Quota == nil {
		return noopQuotaLease{}, nil
	}
	q, err := s.cfg.Quota.Admit(ctx, tenant, QuotaRequest{Agent: agentName, Thread: thread})
	if err != nil {
		return nil, err
	}
	if q == nil {
		return noopQuotaLease{}, nil
	}
	return q, nil
}

// invokeTask serializes queue work on the thread write owner. A busy thread is
// not a terminal execution error for queued work: another worker may still be
// finishing the same at-least-once delivery, or a crashed SQL worker's thread
// lease may not have expired yet. Treating that transient ownership state as a
// failure would acknowledge and delete the only queued copy before it could
// continue. Direct synchronous APIs still report thread conflicts immediately;
// runner workers wait because the queue, not the caller, owns the execution
// lifetime. Lease loss, cancellation and server shutdown still stop the wait
// through ctx.
func (s *Server) invokeTask(ctx context.Context, a Agent, t Task) (*agent.Result, error) {
	// Queue rows are a transport boundary, not trusted construction. Embedded
	// callers can bypass the Enqueue* helpers, so validate the mutually
	// exclusive execution shape at the final execution boundary as well. A
	// malformed row cannot become valid on retry and is therefore terminal.
	if t.Reconcile != nil && (t.ResumeAnswers != nil || t.Input.Key != "" || len(t.Input.Messages) != 0 || len(t.Input.Entries) != 0) {
		return nil, errBadRequest("reconcile task cannot carry input or resume answers")
	}
	if t.Reconcile != nil {
		if err := validateReconcileInput(*t.Reconcile); err != nil {
			return nil, err
		}
	}
	for {
		var res *agent.Result
		var err error
		if t.Reconcile != nil {
			verdict, verdictErr := durableReconcileVerdict(t.Reconcile.Verdict)
			if verdictErr != nil {
				return nil, verdictErr
			}
			// The run id is the default write idempotency key for this queued
			// verdict; an explicit caller-supplied write id also deduplicates
			// independently admitted retries of the same logical operation. If
			// the first worker crashed after a rerun verdict started a new effect
			// outcome, redelivery resumes that paused state instead of applying
			// the old operator decision to the new outcome.
			if verdict.WriteID == "" {
				verdict.WriteID = t.ID
			}
			res, err = a.Reconcile(ctx, t.Thread, t.Reconcile.Key, verdict)
		} else if t.ResumeAnswers != nil {
			// Normalize only after the exact queue payload has been decoded.
			// This is a semantic JSON-number normalization, not a precision
			// loss: it lets integer-typed tool decoders accept mathematically
			// integral spellings such as 12.0 while large integers remain exact.
			t.ResumeAnswers = jsonnum.NormalizeIntegers(t.ResumeAnswers).(map[string]any)
			res, err = a.Resume(ctx, t.Thread, t.ResumeAnswers)
		} else {
			if t.Input.Key == "" {
				t.Input.Key = t.ID
			}
			res, err = a.Invoke(ctx, t.Thread, t.Input)
		}
		if !errors.Is(err, durable.ErrThreadBusy) && !errors.Is(err, log.ErrAlreadyOwned) {
			return res, err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Server) execute(lease Lease) {
	t := lease.Task()
	if _, ok := s.cfg.Agents.Factory(t.Agent); !ok {
		if releasing, ok := lease.(ReleasingLease); ok {
			// Registry state is host-local while SQL queue rows are shared. A row
			// admitted before this worker's registration scan caught up is valid
			// work, just not work this process can construct yet. Releasing it is
			// the only safe outcome here: acknowledging it as failed would delete
			// the durable input before a correctly registered worker could run it.
			// If release itself fails, leave the existing lease to expire rather
			// than converting a transient storage error into terminal loss.
			_ = releaseLease(releasing)
			return
		}
	}
	ctx, cancelCause := context.WithCancelCause(context.Background())
	ctx = contextWithPrincipal(ctx, Principal{Tenant: t.Tenant, User: t.User})
	cancel := func() { cancelCause(nil) }
	s.mu.Lock()
	r := s.runs[t.ID]
	if r == nil {
		r = &runState{id: t.ID, task: t, status: "queued", done: make(chan struct{})}
		s.runs[t.ID] = r
		s.order = append(s.order, t.ID)
	}
	if r.status == "cancelled" {
		shutdown := r.shutdown
		quota := r.quota
		r.quota = nil
		s.mu.Unlock()
		cancel()
		if quota != nil {
			quota.Done(0)
		}
		if !shutdown {
			_ = doneLease(lease, &Run{ID: t.ID, Agent: t.Agent, Thread: t.Thread, Status: "cancelled"})
		}
		return
	}
	if terminalRun(r.status) {
		r.result = nil
		r.err = ""
		r.done = make(chan struct{})
		r.cancels = r.cancels[:0]
		// At-least-once redelivery of an older terminal run starts a fresh
		// execution attempt. A cancellation requested for the prior attempt must
		// not leak into that retry and reclassify its independent outcome.
		r.cancelMu.Lock()
		r.cancelRequested = false
		r.cancelMu.Unlock()
	}
	r.status = "running"
	r.active++
	r.cancels = append(r.cancels, cancel)
	closingAtStart := s.closing
	s.mu.Unlock()
	// Close scans the run table before it closes the queue. A leased SQL task
	// can enter the table just after that scan; because the scan did not see
	// its cancel function, shutdown would otherwise wait for an unbounded
	// thread-ownership retry or long invocation that was never asked to stop.
	// Cancel immediately when the run joined after the scan. When Close scans
	// after registration it invokes the same cancel through r.cancels, so the
	// two orderings converge.
	if closingAtStart {
		cancel()
	}
	defer cancel()
	if interval := lease.RenewInterval(); interval > 0 {
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := renewLease(lease); errors.Is(err, ErrQueueLeaseLost) {
						cancelCause(ErrQueueLeaseLost)
						return
					}
				}
			}
		}()
	}

	s.mu.Lock()
	quota := r.quota
	r.quota = nil
	s.mu.Unlock()
	if quota == nil {
		quota = noopQuotaLease{}
	}
	a, err := s.agent(ctx, t.Agent)
	if err == nil && !t.QuotaAdmitted && quota == (noopQuotaLease{}) {
		if q, qerr := s.admitQuota(ctx, t.Tenant, t.Agent, t.Thread); qerr != nil {
			err = qerr
		} else {
			quota = q
		}
	}
	var res *agent.Result
	validationLeaseLost := false
	if err == nil {
		// Dequeue and local run registration are separate operations. A durable
		// cancellation can therefore commit after this worker leases the row but
		// before its cancel function becomes visible locally. The periodic
		// renewal loop above is intentionally asynchronous and cannot close that
		// handoff by itself: without one synchronous ownership check, the agent
		// could start new model or tool work after cancellation had already
		// succeeded. Renewing here extends a still-valid lease exactly as the
		// background loop does; ErrQueueLeaseLost is the only outcome that proves
		// cancellation or ownership loss, while transient storage errors keep
		// the historical at-least-once behavior instead of inventing a terminal
		// failure for work that may still own the lease.
		if renewErr := renewLease(lease); errors.Is(renewErr, ErrQueueLeaseLost) {
			validationLeaseLost = true
			cancelCause(ErrQueueLeaseLost)
		} else {
			res, err = s.invokeTask(ctx, a, t)
		}
	}
	cancel()
	// context.WithCancelCause retains the first cancellation cause. When a
	// registered run is cancelled locally just before the ownership probe, that
	// cause is already context.Canceled, so cancelCause cannot overwrite it with
	// ErrQueueLeaseLost. The synchronous validation outcome is therefore tracked
	// independently; relying only on context.Cause would turn the skipped
	// invocation into a nil result and panic while classifying the run.
	leaseLoss := validationLeaseLost || errors.Is(context.Cause(ctx), ErrQueueLeaseLost)
	// Settle quota before entering terminal publication. SQL-backed workers and
	// admission paths can observe DoneRun immediately after it commits; if
	// publication preceded this settlement, a follow-up could still see the old
	// concurrency slot or miss the predecessor's token consumption. The usage
	// total depends only on the agent result, so this host callback does not need
	// to run while the per-run cancellation mutex is held.
	candidate := &Run{ID: t.ID, Agent: t.Agent, Thread: t.Thread, Result: res}
	quota.Done(runTokens(candidate))
	// Read the shutdown flag only after quota settlement. A host quota callback
	// can overlap Close; using a closing snapshot taken before that callback
	// would acknowledge and delete recoverable SQL work even though shutdown had
	// already begun when the terminal publication decision was made.
	s.mu.Lock()
	closing := s.closing
	s.mu.Unlock()
	// Serialize classification plus queue acknowledgement with CancelRun on
	// this run's own mutex. If cancellation enters first, a transport-shaped
	// cancellation error is classified as cancelled even when it does not wrap
	// context.Canceled. If the terminal acknowledgement enters first, the
	// terminal outcome has already won the overlapping operation and cancellation
	// cannot rewrite it behind the worker's back. The lock is per run because SQL
	// acknowledgement can wait on storage and must not freeze unrelated threads.
	r.cancelMu.Lock()
	cancelRequested := r.cancelRequested
	if leaseLoss {
		// The ownership probe above can stop execution before the agent produces
		// either a result or an error. That is not successful work: the shared
		// queue row remains authoritative for retry/cancellation state, while
		// this candidate only needs a non-success terminal shape for diagnostics.
		candidate.Status = "cancelled"
	} else if err != nil {
		candidate.Status = "failed"
		if errors.Is(err, context.Canceled) || cancelRequested {
			// Cancellation is cooperative at the model/transport boundary. Some
			// adapters report a canceled streaming request as a provider EOF or
			// network error instead of wrapping context.Canceled. Once the operator
			// cancellation has been accepted locally, that transport-specific shape
			// is still the canceled execution, not an independent model failure.
			candidate.Status = "cancelled"
		}
		candidate.Error = err.Error()
	} else {
		switch res.Status {
		case agent.StatusPaused:
			candidate.Status = "paused"
		case agent.StatusOutcomeUnknown:
			candidate.Status = "outcome_unknown"
		default:
			candidate.Status = "done"
		}
	}
	acked := false
	if !closing && !leaseLoss && !errors.Is(err, context.Canceled) {
		acked = doneLease(lease, candidate) == nil
	}
	r.cancelMu.Unlock()

	_, distributed := s.cfg.Queue.(RunRecordingQueue)
	recoverableShutdown := closing && distributed
	s.mu.Lock()
	r.active--
	switch {
	case leaseLoss:
	case errors.Is(err, context.Canceled):
		// Close skips Done for in-flight work. With a recording queue that
		// unacknowledged row is still recoverable by another worker or a later
		// process, so local shutdown cancellation is not the run's terminal
		// outcome. Leave this process's copy nonterminal; shared cancellation
		// state still wins when the operator explicitly cancelled the row.
		// MemoryQueue has no such recovery ownership, so shutdown cancellation
		// remains terminal there.
		if !recoverableShutdown && !terminalRun(r.status) {
			r.result = candidate.Result
			r.err = candidate.Error
			r.status = "cancelled"
			close(r.done)
			s.pruneRunsLocked()
		}
	case acked && !terminalRun(r.status):
		r.result = candidate.Result
		r.err = candidate.Error
		r.status = candidate.Status
		close(r.done)
		s.pruneRunsLocked()
	}
	s.mu.Unlock()
}

// EnqueueRun queues one agent invocation and returns its run id.
func (s *Server) EnqueueRun(ctx context.Context, agentName, thread string, in agent.Input) (string, error) {
	return s.EnqueueRunFor(ctx, "", agentName, thread, in)
}

// EnqueueRunFor queues one invocation for tenant quota accounting.
func (s *Server) EnqueueRunFor(ctx context.Context, tenant, agentName, thread string, in agent.Input) (string, error) {
	return s.enqueueRunForIdentity(ctx, tenant, "", agentName, thread, in)
}

// EnqueueRunAs queues one invocation under an exact tenant/user identity.
// Protocol adapters normally derive that identity from authenticated requests;
// embedding hosts that construct work inside the service process need the same
// durable attribution rather than an anonymous queue row.
func (s *Server) EnqueueRunAs(ctx context.Context, tenant, user, agentName, thread string, in agent.Input) (string, error) {
	return s.enqueueRunForIdentity(ctx, tenant, user, agentName, thread, in)
}

// enqueueRunForIdentity queues one invocation while preserving the caller
// identity needed by connection-bound SDK agents.
func (s *Server) enqueueRunForIdentity(ctx context.Context, tenant, user, agentName, thread string, in agent.Input) (string, error) {
	return s.enqueueTaskForIdentity(ctx, Task{Agent: agentName, Thread: thread, Tenant: tenant, User: user, Input: in})
}

// EnqueueResume queues answer writes plus the interrupted workflow
// continuation and returns its run id. An empty answers map means
// continuation-only recovery after answers were already written. Queue
// delivery is at-least-once; exact duplicate answer retries are idempotent in
// durable.Resume, while conflicting answers still fail.
func (s *Server) EnqueueResume(ctx context.Context, agentName, thread string, answers map[string]any) (string, error) {
	return s.EnqueueResumeFor(ctx, "", agentName, thread, answers)
}

// EnqueueResumeFor queues one resume for tenant quota accounting.
func (s *Server) EnqueueResumeFor(ctx context.Context, tenant, agentName, thread string, answers map[string]any) (string, error) {
	return s.enqueueResumeForIdentity(ctx, tenant, "", agentName, thread, answers)
}

// EnqueueResumeAs queues one resume under an exact tenant/user identity. The
// answers are validated and copied at admission so a caller cannot mutate a
// memory-queued approval after it has been accepted.
func (s *Server) EnqueueResumeAs(ctx context.Context, tenant, user, agentName, thread string, answers map[string]any) (string, error) {
	return s.enqueueResumeForIdentity(ctx, tenant, user, agentName, thread, answers)
}

func (s *Server) enqueueResumeForIdentity(ctx context.Context, tenant, user, agentName, thread string, answers map[string]any) (string, error) {
	if err := agent.ValidateResumeAnswers(answers); err != nil {
		return "", err
	}
	// Canonicalize through JSON before storing the task in MemoryQueue. Durable
	// resume writes JSON values, so this loses no expressive power; it prevents
	// caller-owned maps or custom mutable values from changing after admission.
	copyOfAnswers := map[string]any{}
	if len(answers) != 0 {
		raw, err := json.Marshal(answers)
		if err != nil {
			return "", err
		}
		// Decode numbers as json.Number rather than float64. Approval edit
		// answers carry the exact tool arguments selected by the operator, and
		// rounding a large integer here would make the worker execute different
		// input from the input that was approved.
		decoded, err := decodeJSONValue(raw)
		if err != nil {
			return "", err
		}
		object, ok := decoded.(map[string]any)
		if !ok {
			return "", errBadRequest("resume answers must be a JSON object")
		}
		copyOfAnswers = jsonnum.NormalizeIntegers(object).(map[string]any)
	}
	return s.enqueueTaskForIdentity(ctx, Task{Agent: agentName, Thread: thread, Tenant: tenant, User: user, ResumeAnswers: copyOfAnswers})
}

// EnqueueReconcile queues one outcome-unknown verdict write plus workflow
// continuation and returns its run id. Queue delivery is at-least-once; exact
// duplicate verdict retries are idempotent in durable.Reconcile. The run ID is
// the default write ID; callers that may retry admission itself can supply
// ReconcileVerdict.WriteID. Conflicting verdicts still fail as immutable audit
// conflicts.
func (s *Server) EnqueueReconcile(ctx context.Context, agentName, thread, key string, verdict ReconcileVerdict) (string, error) {
	return s.EnqueueReconcileFor(ctx, "", agentName, thread, key, verdict)
}

// EnqueueReconcileFor queues one reconcile for tenant quota accounting.
func (s *Server) EnqueueReconcileFor(ctx context.Context, tenant, agentName, thread, key string, verdict ReconcileVerdict) (string, error) {
	return s.enqueueReconcileForIdentity(ctx, tenant, "", agentName, thread, key, verdict)
}

// EnqueueReconcileAs queues one reconcile under an exact tenant/user identity.
// The input is validated and copied at admission so a caller cannot mutate the
// raw result bytes after the verdict has been accepted.
func (s *Server) EnqueueReconcileAs(ctx context.Context, tenant, user, agentName, thread, key string, verdict ReconcileVerdict) (string, error) {
	return s.enqueueReconcileForIdentity(ctx, tenant, user, agentName, thread, key, verdict)
}

func (s *Server) enqueueReconcileForIdentity(ctx context.Context, tenant, user, agentName, thread, key string, verdict ReconcileVerdict) (string, error) {
	input := ReconcileInput{Key: key, Verdict: verdict}
	if err := validateReconcileInput(input); err != nil {
		return "", err
	}
	if err := s.resolveReconcileTarget(ctx, thread, &input); err != nil {
		return "", err
	}
	return s.enqueueTaskForIdentity(ctx, Task{Agent: agentName, Thread: thread, Tenant: tenant, User: user, Reconcile: copyReconcileInput(input)})
}

func (s *Server) enqueueTaskForIdentity(ctx context.Context, task Task) (string, error) {
	if task.Reconcile != nil && (task.ResumeAnswers != nil || task.Input.Key != "" || len(task.Input.Messages) != 0 || len(task.Input.Entries) != 0) {
		return "", errBadRequest("reconcile task cannot carry input or resume answers")
	}
	registration, ok := s.cfg.Agents.registration(task.Agent)
	if !ok {
		return "", errNotFound("agent")
	}
	if err := s.validateAssignmentQueueRoute(ctx, registration.info); err != nil {
		return "", err
	}
	// Bind placement at admission. A durable row can outlive this process and
	// its registry, so the queue row must carry the constraint that was true
	// when the work was accepted rather than depending on mutable catalog state.
	task.Placement = registration.info.Placement
	if err := validatePlacementKey(task.Placement); err != nil {
		return "", err
	}
	var quota QuotaLease
	_, distributed := s.cfg.Queue.(RunRecordingQueue)
	if s.cfg.Quota != nil && !distributed {
		q, err := s.admitQuota(ctx, task.Tenant, task.Agent, task.Thread)
		if err != nil {
			return "", err
		}
		quota = q
	}
	task.ID = id.New("run")
	task.QuotaAdmitted = quota != nil
	if distributed {
		// A recording queue publishes rows to other workers as soon as its
		// admission transaction commits, and that shared row is sufficient for
		// Run/Runs/cancel lookups. Deliberately do not register a never-executed
		// local queued placeholder here: in a worker pool the row may be
		// terminalized by another process, and an unexecuted placeholder would
		// otherwise become stale once the queue's bounded operational retention
		// prunes that row. When a worker on this server wins the race, execute
		// registers the real execution state itself.
		enqueue := s.cfg.Queue.Enqueue
		if registration.info.Remote || (s.cfg.WorkerAssignmentAdmission && registration.info.Placement != "") {
			if assigned, ok := s.cfg.Queue.(workerAssignmentEnqueueQueue); ok {
				// SQL-backed assignment admission validates/creates routing authority in
				// the same transaction that publishes the row. This closes both race
				// directions: revocation or migration committed first is observed, and
				// a failed queue insert cannot leave an orphaned first-use assignment.
				enqueue = assigned.EnqueueWithWorkerAssignment
			}
		}
		if err := enqueue(ctx, task); err != nil {
			return "", err
		}
		return task.ID, nil
	}
	r := &runState{id: task.ID, task: task, quota: quota, status: "queued", done: make(chan struct{})}
	s.mu.Lock()
	s.runs[task.ID] = r
	s.order = append(s.order, task.ID)
	s.pruneRunsLocked()
	s.mu.Unlock()
	if err := s.cfg.Queue.Enqueue(ctx, task); err != nil {
		if quota != nil {
			quota.Done(0)
		}
		s.mu.Lock()
		delete(s.runs, task.ID)
		s.mu.Unlock()
		return "", err
	}
	return task.ID, nil
}

// WaitRun waits for a queued run and returns its final state.
func (s *Server) WaitRun(ctx context.Context, runID string) (*Run, error) {
	shared, recording := s.cfg.Queue.(RunRecordingQueue)
	if !recording {
		s.mu.Lock()
		r := s.runs[runID]
		s.mu.Unlock()
		if r == nil {
			return nil, errNotFound("run")
		}
		s.mu.Lock()
		if terminalRun(r.status) {
			out := snapshotRun(r)
			s.mu.Unlock()
			return out, nil
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.closed:
			// Close and the run's terminal transition can race in either order.
			// Once both channels are ready Go chooses randomly, so re-check the
			// terminal state under the run mutex before reporting shutdown; the
			// server still owns this in-memory result even though it is closed.
			s.mu.Lock()
			if terminalRun(r.status) {
				out := snapshotRun(r)
				s.mu.Unlock()
				return out, nil
			}
			s.mu.Unlock()
			return nil, ErrQueueClosed
		case <-r.done:
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		return snapshotRun(r), nil
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		r := s.runs[runID]
		var local *Run
		if r != nil && terminalRun(r.status) {
			local = snapshotRun(r)
		}
		s.mu.Unlock()
		if local != nil {
			return local, nil
		}
		run, err := shared.Run(ctx, runID)
		if err == nil && terminalRun(run.Status) {
			return run, nil
		}
		if err != nil {
			var nf errNotFound
			if !errors.As(err, &nf) {
				return nil, err
			}
			if r == nil {
				return nil, errNotFound("run")
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.closed:
			// A locally executing distributed run has the same terminal/close
			// select race as the memory-queue path above. Prefer a terminal
			// local result when it is already known; remote shared rows are not
			// refetched during shutdown because this server no longer owns them.
			s.mu.Lock()
			r := s.runs[runID]
			var local *Run
			if r != nil && terminalRun(r.status) {
				local = snapshotRun(r)
			}
			s.mu.Unlock()
			if local != nil {
				return local, nil
			}
			return nil, ErrQueueClosed
		case <-ticker.C:
		}
	}
}

// Run describes a queued invocation.
type Run struct {
	ID     string        `json:"id"`
	Agent  string        `json:"agent"`
	Thread string        `json:"thread"`
	Status string        `json:"status"`
	Result *agent.Result `json:"result,omitempty"`
	Error  string        `json:"error,omitempty"`
}

// RunSummary is the bounded operational view used when listing every known
// run for a thread. It intentionally omits Result: terminal results can carry
// large model transcripts or pending approval payloads, and run discovery
// clients normally need only the identifier and lifecycle state before they
// fetch one full Run or cancel it. Error remains because it is the operator-
// visible reason a terminal run failed and is already exposed by Run.
type RunSummary struct {
	ID     string `json:"id"`
	Agent  string `json:"agent"`
	Thread string `json:"thread"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func snapshotRun(r *runState) *Run {
	s := &Run{ID: r.id, Agent: r.task.Agent, Thread: r.task.Thread, Status: r.status, Result: r.result, Error: r.err}
	return s
}

// CancelRun cancels a running invocation's context. Durable side effects
// are not killed; cancellation is observed at execution boundaries.
func (s *Server) cancelRun(ctx context.Context, runID string) error {
	var quota QuotaLease
	var cancels []context.CancelFunc
	s.mu.Lock()
	r := s.runs[runID]
	if r == nil {
		s.mu.Unlock()
		return errNotFound("run")
	}
	active := r.active != 0
	if active {
		// Copy the execution cancel callbacks while the run table is locked, but
		// do not wait on cancelMu here: a worker may hold that per-run mutex while
		// a SQL acknowledgement is committing, and unrelated server operations must
		// not be frozen behind that storage write.
		cancels = append(cancels, r.cancels...)
	} else {
		select {
		case <-r.done:
		default:
			quota = r.quota
			r.quota = nil
			r.status = "cancelled"
			close(r.done)
		}
	}
	s.mu.Unlock()
	if active {
		// This per-run critical section is the cancellation side of the worker's
		// terminal-acknowledgement ordering. Whichever side enters first defines
		// the outcome of the overlapping operation; once cancellation enters, the
		// worker must classify even transport-shaped cancellation errors as the
		// accepted cancellation rather than as independent provider failures.
		r.cancelMu.Lock()
		r.cancelRequested = true
		for _, cancel := range cancels {
			cancel()
		}
		r.cancelMu.Unlock()
	}
	if quota != nil {
		quota.Done(0)
	}
	if c, ok := s.cfg.Queue.(CancelingQueue); ok {
		return c.CancelTask(ctx, runID)
	}
	return nil
}

type errNotFound string

func (e errNotFound) Error() string { return "serve: " + string(e) + " not found" }

// Runs returns the currently visible operational runs belonging to thread.
// Local memory-queue state is merged with rows exposed by a distributed
// RunListingQueue. The union is important after a service restart: queued SQL
// work admitted by an earlier process is visible before this process leases
// it, while very recent local state remains visible for queues that do not
// implement listing. Resolution uses only summary state: a terminal local
// acknowledgement wins over stale shared in-flight rows, a shared row newer
// than queued wins over preliminary local state, and otherwise local state is
// fresher. Full Run results are deliberately not refetched because they can
// contain the entire model-visible conversation while listing clients need
// only the bounded summary. Ordering is operational (local admission order
// followed by shared rows unknown locally), not durable workflow ordering,
// and clients must not use it as a synchronization signal.
func (s *Server) Runs(ctx context.Context, thread string) ([]RunSummary, error) {
	// Do not require the thread log to exist. Queue-first intake can admit the
	// initial invocation for a webhook thread before Invoke creates that log,
	// and hiding exactly those rows would make them impossible to cancel before
	// execution. An empty result for an unknown thread is acceptable because
	// this is an operational queue projection rather than thread history.
	local, ids := s.localRunSummaries(func(_ string, runThread string) bool { return runThread == thread })
	shared := map[string]RunSummary{}
	if queue, ok := s.cfg.Queue.(RunListingQueue); ok {
		sharedRuns, err := queue.Runs(ctx, thread)
		if err != nil {
			return nil, err
		}
		for _, run := range sharedRuns {
			shared[run.ID] = run
			ids = appendRunSummaryID(ids, run.ID)
		}
	}
	return mergeRunSummaries(local, shared, ids), nil
}

// RunsForAgent returns the currently retained operational summaries for one
// agent across all threads. Unlike per-thread discovery, this projection can
// find queue-first work admitted for a not-yet-created thread; that is the
// shape a host must check before destructive workspace operations such as a
// checkpoint rollback. The projection is not a lease or admission interlock:
// callers use it as a fail-closed preflight and still need their normal
// workspace execution serialization. Shared rows are included when the
// injected queue implements RunAgentListingQueue; the memory queue remains
// visible through this server's local runner state.
func (s *Server) RunsForAgent(ctx context.Context, agentName string) ([]RunSummary, error) {
	local, ids := s.localRunSummaries(func(runAgent string, _ string) bool { return runAgent == agentName })
	shared := map[string]RunSummary{}
	if queue, ok := s.cfg.Queue.(RunAgentListingQueue); ok {
		sharedRuns, err := queue.RunsForAgent(ctx, agentName)
		if err != nil {
			return nil, err
		}
		for _, run := range sharedRuns {
			shared[run.ID] = run
			ids = appendRunSummaryID(ids, run.ID)
		}
	}
	return mergeRunSummaries(local, shared, ids), nil
}

// localRunSummaries snapshots this server's operational runs in stable
// admission order. The predicate receives the task's agent and thread because
// per-thread console discovery and workspace-wide destructive-operation
// guards need the same local/shared merge semantics.
func (s *Server) localRunSummaries(match func(agentName, thread string) bool) (map[string]RunSummary, []string) {
	local := map[string]RunSummary{}
	ids := []string{}
	s.mu.Lock()
	for _, runID := range s.order {
		r := s.runs[runID]
		if r != nil && match(r.task.Agent, r.task.Thread) {
			local[runID] = RunSummary{ID: runID, Agent: r.task.Agent, Thread: r.task.Thread, Status: r.status, Error: r.err}
			ids = appendRunSummaryID(ids, runID)
		}
	}
	s.mu.Unlock()
	return local, ids
}

func appendRunSummaryID(ids []string, id string) []string {
	if id == "" {
		return ids
	}
	for _, existing := range ids {
		if existing == id {
			return ids
		}
	}
	return append(ids, id)
}

// mergeRunSummaries applies the terminal/local versus shared queued state
// rules once for both listing dimensions. A terminal local result is the most
// precise final state for this server's execution. Otherwise a non-queued
// shared row represents progress observed by another worker or a restart;
// a merely queued shared row must not hide richer local execution metadata.
func mergeRunSummaries(local, shared map[string]RunSummary, ids []string) []RunSummary {
	out := make([]RunSummary, 0, len(ids))
	for _, runID := range ids {
		localRun, hasLocal := local[runID]
		sharedRun, hasShared := shared[runID]
		switch {
		case hasLocal && terminalRun(localRun.Status):
			out = append(out, localRun)
		case hasShared && (!hasLocal || sharedRun.Status != "queued"):
			out = append(out, sharedRun)
		case hasLocal:
			out = append(out, localRun)
		}
	}
	return out
}

// Run returns the current state of runID when it belongs to thread.
func (s *Server) Run(ctx context.Context, thread, runID string) (*Run, error) {
	s.mu.Lock()
	r := s.runs[runID]
	var local *Run
	if r != nil && r.task.Thread == thread {
		local = snapshotRun(r)
	}
	s.mu.Unlock()
	if local != nil && terminalRun(local.Status) {
		return local, nil
	}
	if shared, ok := s.cfg.Queue.(RunRecordingQueue); ok {
		run, err := shared.Run(ctx, runID)
		if err == nil {
			if run.Thread != thread {
				return nil, errNotFound("run")
			}
			if local == nil || run.Status != "queued" {
				return run, nil
			}
		} else {
			var nf errNotFound
			if !errors.As(err, &nf) {
				return nil, err
			}
		}
	}
	if local == nil {
		return nil, errNotFound("run")
	}
	return local, nil
}

// CancelRun cancels runID when it belongs to thread.
func (s *Server) CancelRun(ctx context.Context, thread, runID string) error {
	s.mu.Lock()
	r := s.runs[runID]
	match := r != nil && r.task.Thread == thread
	s.mu.Unlock()
	if match {
		return s.cancelRun(ctx, runID)
	}
	shared, ok := s.cfg.Queue.(RunRecordingQueue)
	if !ok {
		return errNotFound("run")
	}
	run, err := shared.Run(ctx, runID)
	if err != nil {
		return err
	}
	if run.Thread != thread {
		return errNotFound("run")
	}
	if c, ok := s.cfg.Queue.(CancelingQueue); ok {
		return c.CancelTask(ctx, runID)
	}
	return errNotFound("run")
}

// Close releases the queue, cancels unfinished runs, and waits for workers.
// Registered agents are owned by their factories.
func (s *Server) Close() error {
	// Wake polling waiters before waiting for worker shutdown. Distributed SQL
	// rows intentionally survive Close for another worker or a later process,
	// so there may be no local runState whose done channel can terminate a
	// WaitRun call on this server instance.
	s.closeOnce.Do(func() { close(s.closed) })
	if s.trigCancel != nil {
		s.trigCancel()
	}
	var quotas []QuotaLease
	s.mu.Lock()
	s.closing = true
	for _, r := range s.runs {
		if r.active != 0 {
			for _, cancel := range r.cancels {
				cancel()
			}
			continue
		}
		select {
		case <-r.done:
		default:
			if r.quota != nil {
				quotas = append(quotas, r.quota)
				r.quota = nil
			}
			r.status = "cancelled"
			r.shutdown = true
			close(r.done)
		}
	}
	s.mu.Unlock()
	for _, quota := range quotas {
		quota.Done(0)
	}
	err := s.cfg.Queue.Close()
	s.wg.Wait()
	s.mu.Lock()
	closers := append([]io.Closer(nil), s.sdkClosers...)
	s.sdkClosers = nil
	s.mu.Unlock()
	for _, closer := range closers {
		if closeErr := closer.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	return err
}
