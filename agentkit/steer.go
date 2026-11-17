package agentkit

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/schema"
)

// SteerQueue holds input sent to a running thread (the engine's steer):
// it is folded into the conversation before the thread's next model call.
// Items stay queued until they show up in the thread, so a recovered or
// re-run step never loses or repeats one.
type SteerQueue interface {
	Push(ctx context.Context, thread string, m schema.Message) error
	// Pending lists the thread's queued messages, oldest first.
	Pending(ctx context.Context, thread string) ([]schema.Message, error)
	// Ack drops queued messages by id (they reached the thread).
	Ack(ctx context.Context, thread string, ids []string) error
}

// NewMemorySteerQueue is an in-process SteerQueue.
func NewMemorySteerQueue() SteerQueue { return &memSteer{q: map[string][]schema.Message{}} }

type memSteer struct {
	mu sync.Mutex
	q  map[string][]schema.Message
}

func (s *memSteer) Push(_ context.Context, thread string, m schema.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.q[thread] = append(s.q[thread], m)
	return nil
}

func (s *memSteer) Pending(_ context.Context, thread string) ([]schema.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.q[thread]), nil
}

func (s *memSteer) Ack(_ context.Context, thread string, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.q[thread] = slices.DeleteFunc(s.q[thread], func(m schema.Message) bool { return slices.Contains(ids, m.ID) })
	if len(s.q[thread]) == 0 {
		delete(s.q, thread)
	}
	return nil
}

// NewStoreSteerQueue keeps queued input in a long-term store (namespace
// ["steer", thread]): durable, and shared by processes on one database.
func NewStoreSteerQueue(st kvstore.Store) SteerQueue { return &kvSteer{st: st} }

type kvSteer struct{ st kvstore.Store }

func steerNS(thread string) []string {
	if thread == "" {
		thread = "_"
	}
	return []string{"steer", thread}
}

type steerItem struct {
	Message schema.Message `json:"message"`
	At      time.Time      `json:"at"`
}

func (s *kvSteer) Push(ctx context.Context, thread string, m schema.Message) error {
	return s.st.Put(ctx, steerNS(thread), m.ID, steerItem{Message: m, At: time.Now().UTC()}, kvstore.NoIndex())
}

func (s *kvSteer) Pending(ctx context.Context, thread string) ([]schema.Message, error) {
	items, err := s.st.Search(ctx, kvstore.Query{Prefix: steerNS(thread), Limit: 1000})
	if err != nil {
		return nil, err
	}
	var all []steerItem
	for _, it := range items {
		var si steerItem
		if it.Decode(&si) == nil {
			all = append(all, si)
		}
	}
	slices.SortStableFunc(all, func(a, b steerItem) int { return a.At.Compare(b.At) })
	out := make([]schema.Message, len(all))
	for i, si := range all {
		out[i] = si.Message
	}
	return out, nil
}

func (s *kvSteer) Ack(ctx context.Context, thread string, ids []string) error {
	for _, i := range ids {
		if err := s.st.Delete(ctx, steerNS(thread), i); err != nil {
			return err
		}
	}
	return nil
}

// WithSteering lets callers send input to a running thread (Agent.Steer):
// before every model call, queued messages are appended to the
// conversation.
func WithSteering(q SteerQueue) Option { return func(c *config) error { c.steer = q; return nil } }

// ErrNoSteering reports Steer on an agent built without WithSteering.
var ErrNoSteering = errors.New("agentkit: the agent has no steer queue (WithSteering)")

// Steer queues text for thread; a running invocation folds it in before
// its next model call, an idle thread at its next Invoke.
func (a *Agent) Steer(ctx context.Context, thread string, msgs ...schema.Message) error {
	if a.cfg.steer == nil {
		return ErrNoSteering
	}
	for _, m := range msgs {
		if m.ID == "" {
			m.ID = id.New("steer")
		}
		if m.Role == "" {
			m.Role = schema.RoleUser
		}
		if m.CreatedAt.IsZero() {
			m.CreatedAt = time.Now().UTC()
		}
		if err := a.cfg.steer.Push(ctx, thread, m); err != nil {
			return err
		}
	}
	return nil
}

// steering is the before_model hook draining the queue.
type steering struct{ q SteerQueue }

func (steering) Name() string { return "steering" }

// steerApplied lists the queued inputs already folded into the thread.
var steerApplied = kernel.NewReducedChannel("steer_applied", kernel.Append[string])

func (steering) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{steerApplied} }

// fold returns the writes that add the queued messages not yet in msgs
// (nil when none): input after a user message joins it (alternation).
func (s steering) fold(ctx context.Context, thread string, msgs []schema.Message, applied []string) ([]kernel.Write, []schema.Message, error) {
	pending, err := s.q.Pending(ctx, thread)
	if err != nil || len(pending) == 0 {
		return nil, nil, err
	}
	have := map[string]bool{}
	for _, id := range applied {
		have[id] = true
	}
	for _, m := range msgs {
		have[m.ID] = true
	}
	var add []schema.Message
	var done, ids []string
	for _, m := range pending {
		if have[m.ID] {
			done = append(done, m.ID) // already in the thread: drop from the queue
		} else {
			add = append(add, m)
			ids = append(ids, m.ID)
		}
	}
	if len(done) > 0 {
		_ = s.q.Ack(ctx, thread, done)
	}
	if len(add) == 0 {
		return nil, nil, nil
	}
	if n := len(msgs); n > 0 && msgs[n-1].Role == schema.RoleUser {
		last := msgs[n-1]
		last.Content = slices.Clone(last.Content)
		for _, m := range add {
			last.Content = append(last.Content, m.Content...)
		}
		add = []schema.Message{last}
	}
	return []kernel.Write{Messages.Set(add), steerApplied.Set(ids)}, add, nil
}

func (s steering) BeforeModel(ctx context.Context, c *Context) error {
	// fold only reads the messages (it changes a copy of the last one)
	ws, _, err := s.fold(ctx, c.Thread, Messages.Shared(c.State), steerApplied.Get(c.State))
	c.Write(ws...)
	return err
}

// maxSteerRestarts bounds how often one model call is redone for input
// that arrived while it ran.
const maxSteerRestarts = 3

// WrapModelCall redoes the call when input arrived while the model was
// answering (the engine's steer during a model call): the reply is
// discarded and the model answers again with the input folded in.
func (s steering) WrapModelCall(ctx context.Context, r *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	thread := ""
	if r.Runtime != nil {
		thread = r.Runtime.Thread
	}
	applied := steerApplied.Get(r.State)
	var extra []kernel.Write
	cur := r
	for i := 0; ; i++ {
		resp, err := next(ctx, cur)
		if err != nil || resp == nil || i >= maxSteerRestarts {
			return withWrites(resp, extra), err
		}
		ws, added, ferr := s.fold(ctx, thread, cur.Messages, applied)
		if ferr != nil || len(ws) == 0 {
			return withWrites(resp, extra), ferr
		}
		applied = append(applied, written[string](ws, steerApplied.Name())...)
		extra = append(extra, ws...)
		cp := *cur
		cp.Messages = mergeByID(cur.Messages, added)
		cur = &cp
	}
}

// withWrites prepends ws to resp's writes (they describe the context the
// reply answers, so they apply before it).
func withWrites(resp *ModelResponse, ws []kernel.Write) *ModelResponse {
	if resp == nil || len(ws) == 0 {
		return resp
	}
	out := *resp
	out.Writes = append(slices.Clone(ws), resp.Writes...)
	return &out
}

// mergeByID replaces messages with the same id and appends new ones.
func mergeByID(msgs, upd []schema.Message) []schema.Message {
	out := slices.Clone(msgs)
	for _, m := range upd {
		if i := slices.IndexFunc(out, func(o schema.Message) bool { return o.ID == m.ID }); i >= 0 {
			out[i] = m
		} else {
			out = append(out, m)
		}
	}
	return out
}

var (
	_ BeforeModelHook   = steering{}
	_ WrapModelCallHook = steering{}
)
