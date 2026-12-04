package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/threads3/threads3/kernel/kvstore"
)

// TaskEnv runs a node outside a compiled graph: an external scheduler
// (agentkit's session loop) keeps its own records and gives the task its
// identity, the answers of its earlier attempts and where its sub-records
// go. Inside the node Interrupt, InterruptFor, Journal, BeginEffect,
// Emit, Info, GetRuntime and AfterCommit behave as in a graph.
type TaskEnv struct {
	Info TaskInfo
	// Resumes answer the task's Interrupt calls in order; Keyed its
	// InterruptFor calls by key.
	Resumes []json.RawMessage
	Keyed   map[string]json.RawMessage
	// Reconcile is the verdict on an unknown effect (BeginEffect returns
	// it once).
	Reconcile *Reconcile
	// Journal holds the sub-steps earlier attempts recorded.
	Journal map[string]json.RawMessage
	// Context and Store are the invocation's Runtime values (a nested
	// graph inherits the ones it leaves unset).
	Context any
	Store   kvstore.Store
	// Emit receives the node's custom events (nil = dropped).
	Emit func(Event)
	// Begin durably marks a side effect (BeginEffect): it must be stored
	// before Begin returns. Abandon closes the mark after a known failure
	// or pause. Nil Begin makes BeginEffect fail.
	Begin   func(info json.RawMessage) error
	Abandon func() error
	// Record durably stores a journaled sub-step (Journal); nil makes
	// Journal fail.
	Record func(key string, value json.RawMessage) error
	// JournalRun, when set, runs a journaled sub-step through the
	// scheduler's own durable mechanism before Record-backed replay.
	JournalRun func(ctx context.Context, key string, fn func() (json.RawMessage, error)) (json.RawMessage, error)
}

// TaskInterrupt is the pause a task stopped at: Key for InterruptFor,
// else Index (the position of the Interrupt call).
type TaskInterrupt struct {
	Index int
	Key   string
	Value json.RawMessage
}

// TaskOutcome is what a node run by RunTask did: its Command, or the
// pause it stopped at. AfterCommit holds the node's AfterCommit hooks:
// run them once the outcome is durable.
type TaskOutcome struct {
	Command     *Command
	Interrupt   *TaskInterrupt
	AfterCommit []func()
}

// ErrNoCommitter reports an OnCommit hook in a task whose scheduler has no
// transaction to run it in.
var ErrNoCommitter = errors.New("kernel: OnCommit needs a transactional checkpointer")

// RunTask runs fn on s as task env.Info. A pause is an outcome, not an
// error; a failing or panicking node is a *NodeError. Errors and pauses
// after BeginEffect call env.Abandon (a cancellation leaves the mark open,
// so the outcome stays unknown).
func RunTask(ctx context.Context, env TaskEnv, fn Node, s State) (TaskOutcome, error) {
	begin, record := env.Begin, env.Record
	if begin == nil {
		begin = func(json.RawMessage) error { return errors.New("kernel: this scheduler records no effects") }
	}
	if record == nil {
		record = func(string, json.RawMessage) error { return errors.New("kernel: this scheduler records no journal") }
	}
	tc := &taskCtx{info: env.Info, resumes: env.Resumes, keyed: env.Keyed, reconcile: env.Reconcile,
		journal: maps.Clone(env.Journal), begin: begin, record: record, journalRun: env.JournalRun, emit: env.Emit}
	rc := &runCtx{context: env.Context, store: env.Store}
	if parent, ok := ctx.Value(runCtxKey{}).(*runCtx); ok {
		if rc.context == nil {
			rc.context = parent.context
		}
		if rc.store == nil {
			rc.store = parent.store
		}
		rc.subgraphs, rc.debug = parent.subgraphs, parent.debug
	}
	ctx = context.WithValue(context.WithValue(ctx, runCtxKey{}, rc), taskCtxKey{}, tc)
	cmd, err := callNode(ctx, fn, s)
	if err != nil && tc.began && ctx.Err() == nil && env.Abandon != nil {
		if aerr := env.Abandon(); aerr != nil {
			return TaskOutcome{}, aerr
		}
	}
	if ie, ok := asInterrupt(err); ok {
		return TaskOutcome{Interrupt: &TaskInterrupt{Index: ie.index, Key: ie.key, Value: ie.value}}, nil
	}
	if err != nil {
		return TaskOutcome{}, &NodeError{Node: env.Info.Node, Err: err}
	}
	if len(tc.hooks) > 0 {
		return TaskOutcome{}, &NodeError{Node: env.Info.Node, Err: ErrNoCommitter}
	}
	if cmd != nil && cmd.ToParent {
		return TaskOutcome{}, &NodeError{Node: env.Info.Node, Err: errors.New("Command.ToParent outside a subgraph")}
	}
	if cmd != nil {
		if _, err := toCk(cmd.Update); err != nil {
			return TaskOutcome{}, &NodeError{Node: env.Info.Node, Err: err}
		}
	}
	return TaskOutcome{Command: cmd, AfterCommit: tc.after}, nil
}

// Apply returns s with ws applied as one step's writes, in order, through
// the reducers of defs (a graph's channels): a channel not in defs, or a
// last-value channel written twice, is ErrInvalidUpdate. s is unchanged.
func (s State) Apply(defs []ChannelDef, ws ...Write) (State, error) {
	byName := make(map[string]ChannelDef, len(defs))
	for _, d := range defs {
		byName[d.Name()] = d
	}
	out := make(vals, len(s.values)+len(ws))
	maps.Copy(out, s.values)
	written := map[string]bool{}
	for _, w := range ws {
		if w.err != nil {
			return s, fmt.Errorf("%w: channel %s: encode: %v", ErrInvalidUpdate, w.Channel, w.err)
		}
		ch := byName[w.Channel]
		if ch == nil {
			return s, fmt.Errorf("%w: unknown channel %q", ErrInvalidUpdate, w.Channel)
		}
		if written[w.Channel] && !ch.reduced() {
			return s, fmt.Errorf("%w: channel %q written twice in one step without a reducer", ErrInvalidUpdate, w.Channel)
		}
		nv, err := ch.reduce(out[w.Channel], w.Value)
		if err != nil {
			return s, fmt.Errorf("%w: %v", ErrInvalidUpdate, err)
		}
		out[w.Channel] = nv
		written[w.Channel] = true
	}
	return State{values: out}, nil
}

// Writes returns new input's writes (nil for a resume or a continue).
func (in *Input) Writes() []Write {
	if in == nil {
		return nil
	}
	return in.writes
}

// Resumed returns the input's single resume value (ok = a Resume input).
func (in *Input) Resumed() (json.RawMessage, bool) {
	if in == nil || in.resume == nil {
		return nil, false
	}
	return *in.resume, true
}

// ResumedEach returns the answers of a ResumeEach input by pause id.
func (in *Input) ResumedEach() map[string]json.RawMessage {
	if in == nil {
		return nil
	}
	return in.resumeEach
}

// Err is the error building the input (an unencodable value).
func (in *Input) Err() error {
	if in == nil {
		return nil
	}
	return in.err
}

// IsContinue reports a nil input: continue the thread from where it
// stopped.
func (in *Input) IsContinue() bool { return in == nil }
