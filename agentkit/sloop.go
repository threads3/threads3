package agentkit

import (
	"context"
	"errors"
	"iter"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
)

// WithSessionStore runs the agent's threads on a session log — the only
// thread runtime: one session per thread (SessionID) holds the
// conversation as Message entries — the single copy, so log.Load
// shows the thread as the model sees it — and the scheduler's steps and
// task outcomes as agentkit.* entries. The agent's graph, middleware and
// tools are unchanged: every hook, the model call and each tool call run
// as tasks with kernel semantics (kernel.RunTask: Interrupt and
// InterruptFor pauses, Journal, BeginEffect and Reconcile, Emit), a
// finished task is never run again, and a thread resumes from the log
// alone after a crash.
//
// The session's write handle is the thread's lock: a second writer —
// another process on a NewJSONL store too — waits (MultitaskEnqueue) or
// fails with kernel.ErrThreadBusy (MultitaskReject). Durability: sync
// (default) flushes every outcome; async and exit flush when the
// invocation ends; an effect mark (BeginEffect) is always flushed first.
//
// Without the option the agent uses an in-memory session store. Build
// projections from the log with WithCommitObserver or a session
// projection — there is no host transaction to commit into. Graph()
// describes the topology only: history and time travel are the
// session's.
func WithSessionStore(st log.Store) Option {
	return func(c *config) error {
		if st == nil {
			return errors.New("agentkit: WithSessionStore(nil)")
		}
		c.sessions = st
		return nil
	}
}

// SessionID is the session a thread is stored in (WithSessionStore,
// WithSessionLog): the thread id when it is a valid session id, else
// "t-" and a hash of it.
func SessionID(thread string) string { return (&SessionLog{}).SessionID(thread) }

// topology is the agent's graph as the session loop schedules it.
type topology struct {
	nodes    map[string]kernel.Node
	edges    map[string][]string
	start    string
	sendFrom string
	route    func(kernel.State) []kernel.Send
}

func newTopology() *topology {
	return &topology{nodes: map[string]kernel.Node{}, edges: map[string][]string{}}
}

// pause is a pending interrupt with what answering it records.
func (a *Agent) sessionRun(ctx context.Context, cfg kernel.Config, in *kernel.Input, emit func(kernel.Event) error) (*kernel.Result, error) {
	if cfg.CheckpointID != "" {
		return nil, errors.New("agentkit: sessions have no checkpoints (the log is the history); CheckpointID does not apply")
	}
	return a.sessionRunDurable(ctx, cfg, in, emit)
}

// sessionEvents streams sessionRun (the run in its own goroutine, a
// buffered pipeline with backpressure; breaking out cancels it).
func (a *Agent) sessionEvents(ctx context.Context, cfg kernel.Config, in *kernel.Input) iter.Seq2[kernel.Event, error] {
	return func(yield func(kernel.Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		ch := make(chan kernel.Event, 64)
		var err error
		go func() {
			defer close(ch)
			_, err = a.sessionRun(ctx, cfg, in, func(ev kernel.Event) error {
				select {
				case ch <- ev:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		for ev := range ch {
			if !yield(ev, nil) {
				cancel()
				for range ch {
				}
				return
			}
		}
		if err != nil {
			yield(kernel.Event{}, err)
		}
	}
}

// sessionState is the thread's snapshot read from its log.
func (a *Agent) sessionState(ctx context.Context, thread string) (*kernel.Snapshot, error) {
	session := SessionID(thread)
	if _, err := a.cfg.sessions.Stat(ctx, session); errors.Is(err, log.ErrNotFound) {
		return nil, kernel.ErrNoThread
	} else if err != nil {
		return nil, err
	}
	state, err := a.compatState(ctx, session)
	if err != nil {
		return nil, err
	}
	run, err := a.compatRun(ctx, thread, kernel.Thread(thread), nil)
	if err != nil {
		return nil, err
	}
	return &kernel.Snapshot{ThreadID: thread, Source: "session", State: state, Interrupts: compatPending(run.Pending)}, nil
}
