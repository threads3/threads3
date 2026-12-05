// Package serve is the open server kernel for threads3 agents: an agent
// registry, a runner over a queue, and REST/SSE protocol adapters.
package serve

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// Agent is the agent surface the server runs. *agent.Agent and
// *deep.Agent satisfy it.
type Agent interface {
	Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error)
	Stream(ctx context.Context, thread string, in agent.Input) iter.Seq2[agent.Event, error]
	Resume(ctx context.Context, thread string, answers map[string]any) (*agent.Result, error)
	ResumeStream(ctx context.Context, thread string, answers map[string]any) iter.Seq2[agent.Event, error]
	Reconcile(ctx context.Context, thread, key string, v durable.Verdict) (*agent.Result, error)
	Steer(ctx context.Context, thread string, msgs ...schema.Message) error
}

// AgentFactory builds or returns the named agent. Factories may cache
// agents; they must be safe for concurrent use.
type AgentFactory func(context.Context) (Agent, error)

// Registry is the server's agent directory.
type Registry struct {
	mu sync.RWMutex
	m  map[string]AgentFactory
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{m: map[string]AgentFactory{}} }

// Register adds or replaces a named agent factory.
func (r *Registry) Register(name string, f AgentFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]AgentFactory{}
	}
	r.m[name] = f
}

// Factory returns the named factory.
func (r *Registry) Factory(name string) (AgentFactory, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.m[name]
	return f, ok
}

// Agents returns the registered names in unspecified order.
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

// Task is one queued unit of work.
type Task struct {
	ID     string
	Agent  string
	Thread string
	Input  agent.Input
}

// Queue accepts runner work. MemoryQueue is the phase-2 core default;
// durable SQL queues are protocol-independent extensions.
type Queue interface {
	Enqueue(ctx context.Context, t Task) error
	Dequeue(ctx context.Context) (Task, bool)
	Close() error
}

// MemoryQueue is an in-process FIFO queue.
type MemoryQueue struct {
	ch     chan Task
	closed chan struct{}
	once   sync.Once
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
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.closed:
		return errors.New("serve: queue closed")
	case q.ch <- t:
		return nil
	default:
		return errors.New("serve: queue full")
	}
}

// Close closes the queue.
func (q *MemoryQueue) Close() error {
	q.once.Do(func() { close(q.closed) })
	return nil
}

// Dequeue removes the next task.
func (q *MemoryQueue) Dequeue(ctx context.Context) (Task, bool) {
	select {
	case <-ctx.Done():
		return Task{}, false
	case t := <-q.ch:
		return t, true
	case <-q.closed:
		return Task{}, false
	}
}

// Config configures a Server.
type Config struct {
	Agents  *Registry
	Store   log.Store
	Queue   Queue
	Workers int
}

// Server is the protocol-independent service kernel plus REST adapter.
type Server struct {
	cfg  Config
	mu   sync.Mutex
	runs map[string]*runState
}

type runState struct {
	id     string
	task   Task
	status string
	result *agent.Result
	err    string
	done   chan struct{}
	cancel context.CancelFunc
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
	if cfg.Queue == nil {
		cfg.Queue = NewMemoryQueue(64)
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	s := &Server{cfg: cfg, runs: map[string]*runState{}}
	for range cfg.Workers {
		go s.worker()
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

func (s *Server) worker() {
	for {
		t, ok := s.cfg.Queue.Dequeue(context.Background())
		if !ok {
			return
		}
		s.execute(t)
	}
}

func (s *Server) execute(t Task) {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	r := s.runs[t.ID]
	if r == nil || r.status == "cancelled" {
		s.mu.Unlock()
		cancel()
		return
	}
	r.status = "running"
	r.cancel = cancel
	s.mu.Unlock()
	defer cancel()

	a, err := s.agent(ctx, t.Agent)
	var res *agent.Result
	if err == nil {
		res, err = a.Invoke(ctx, t.Thread, t.Input)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r.result = res
	if err != nil {
		r.status = "failed"
		if errors.Is(err, context.Canceled) {
			r.status = "cancelled"
		}
		r.err = err.Error()
	} else {
		r.status = "done"
	}
	close(r.done)
}

// EnqueueRun queues one agent invocation and returns its run id.
func (s *Server) EnqueueRun(ctx context.Context, agentName, thread string, in agent.Input) (string, error) {
	if _, err := s.agent(ctx, agentName); err != nil {
		return "", err
	}
	t := Task{ID: id.New("run"), Agent: agentName, Thread: thread, Input: in}
	r := &runState{id: t.ID, task: t, status: "queued", done: make(chan struct{})}
	s.mu.Lock()
	s.runs[t.ID] = r
	s.mu.Unlock()
	if err := s.cfg.Queue.Enqueue(ctx, t); err != nil {
		s.mu.Lock()
		delete(s.runs, t.ID)
		s.mu.Unlock()
		return "", err
	}
	return t.ID, nil
}

// WaitRun waits for a queued run and returns its final state.
func (s *Server) WaitRun(ctx context.Context, runID string) (*Run, error) {
	s.mu.Lock()
	r := s.runs[runID]
	s.mu.Unlock()
	if r == nil {
		return nil, errNotFound("run")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.done:
	}
	return snapshotRun(r), nil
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

func snapshotRun(r *runState) *Run {
	s := &Run{ID: r.id, Agent: r.task.Agent, Thread: r.task.Thread, Status: r.status, Result: r.result, Error: r.err}
	return s
}

// CancelRun cancels a running invocation's context. Durable side effects
// are not killed; cancellation is observed at execution boundaries.
func (s *Server) cancelRun(runID string) error {
	s.mu.Lock()
	r := s.runs[runID]
	if r == nil {
		s.mu.Unlock()
		return errNotFound("run")
	}
	if r.cancel != nil {
		r.cancel()
	} else {
		select {
		case <-r.done:
		default:
			r.status = "cancelled"
			close(r.done)
		}
	}
	s.mu.Unlock()
	return nil
}

type errNotFound string

func (e errNotFound) Error() string { return "serve: " + string(e) + " not found" }

// Run returns the current state of runID when it belongs to thread.
func (s *Server) Run(thread, runID string) (*Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runs[runID]
	if r == nil || r.task.Thread != thread {
		return nil, errNotFound("run")
	}
	return snapshotRun(r), nil
}

// CancelRun cancels runID when it belongs to thread.
func (s *Server) CancelRun(thread, runID string) error {
	s.mu.Lock()
	r := s.runs[runID]
	match := r != nil && r.task.Thread == thread
	s.mu.Unlock()
	if !match {
		return errNotFound("run")
	}
	return s.cancelRun(runID)
}

// Close releases the queue. Registered agents are owned by their factories.
func (s *Server) Close() error { return s.cfg.Queue.Close() }
