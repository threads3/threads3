package agent

import (
	"context"
	"encoding/json"
	"iter"
	"sync"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// EventKind identifies an agent stream event.
type EventKind string

const (
	EventTextDelta     EventKind = model.EventTextDelta
	EventThinkingDelta EventKind = model.EventThinkingDelta
	EventToolCallDelta EventKind = model.EventToolCallDelta
	// EventMessage is a persistent message entry committed to the thread log.
	EventMessage EventKind = "message"
	// EventToolStart and EventToolResult are transient tool lifecycle events.
	// For journaled tool calls, resume can emit a first result without a
	// second start, and completed calls do not emit either event on replay.
	EventToolStart  EventKind = "tool_start"
	EventToolResult EventKind = "tool_result"
	// EventCustom carries middleware and tool events emitted with Emit.
	EventCustom EventKind = "custom"
	// EventResult is the final agent result of this invocation.
	EventResult EventKind = "result"
)

// Event is one streamed increment. Delta events are transient; Message and
// Result events are derived from persistent log state.
type Event struct {
	Kind  EventKind `json:"kind"`
	Agent string    `json:"agent,omitempty"`
	// Task is the top-level delegated task id when a parent agent forwarded
	// this event from a sub-agent.
	Task  string `json:"task,omitempty"`
	Index int    `json:"index,omitempty"`
	// Seq is the thread-log sequence for persistent message events.
	Seq   int64  `json:"seq,omitempty"`
	Delta string `json:"delta,omitempty"`
	// Text is Delta for text increments; lifecycle adapters may use it for
	// their human-readable summary.
	Text       string          `json:"text,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	ToolName   string          `json:"tool_name,omitempty"`
	Message    *schema.Message `json:"message,omitempty"`
	Tool       *ToolEvent      `json:"tool,omitempty"`
	Custom     json.RawMessage `json:"custom,omitempty"`
	Result     *Result         `json:"result,omitempty"`
}

// ToolEvent describes a tool execution lifecycle event.
type ToolEvent struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input,omitempty"`
	Output   string          `json:"output,omitempty"`
	IsError  bool            `json:"is_error,omitempty"`
	Duration time.Duration   `json:"duration,omitempty"`
}

type eventContextKey struct{}

type eventSink struct {
	agent  *Agent
	thread string
}

// ForwardTask republishes a nested agent event as part of task. It is the
// attribution-aware form of Forward for delegated sub-agent work.
func ForwardTask(ctx context.Context, child, task string, ev Event) {
	if ev.Agent == "" {
		ev.Agent = child
	}
	ev.Task = task
	Forward(ctx, ev)
}

// Emit streams a custom event to current Stream subscribers. Events are
// transient execution observability, never persisted in the thread log.
func Emit(ctx context.Context, v any) {
	sink, ok := ctx.Value(eventContextKey{}).(eventSink)
	if !ok {
		return
	}
	raw, err := json.Marshal(v)
	if err != nil {
		raw, _ = json.Marshal(map[string]string{"error": "agent custom event does not encode as JSON"})
	}
	sink.agent.events.publish(sink.thread, Event{Kind: EventCustom, Agent: sink.agent.cfg.Name, Custom: raw})
}

type eventBroker struct {
	mu   sync.Mutex
	subs map[string]map[chan Event]bool
}

func (b *eventBroker) subscribe(thread string) (<-chan Event, func()) {
	ch := make(chan Event, 256)
	b.mu.Lock()
	if b.subs == nil {
		b.subs = map[string]map[chan Event]bool{}
	}
	if b.subs[thread] == nil {
		b.subs[thread] = map[chan Event]bool{}
	}
	b.subs[thread][ch] = true
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs[thread], ch)
		if len(b.subs[thread]) == 0 {
			delete(b.subs, thread)
		}
		b.mu.Unlock()
	}
}

func (b *eventBroker) publish(thread string, ev Event) {
	b.mu.Lock()
	chs := make([]chan Event, 0, len(b.subs[thread]))
	for ch := range b.subs[thread] {
		chs = append(chs, ch)
	}
	b.mu.Unlock()
	for _, ch := range chs {
		select {
		case ch <- ev:
		default:
		}
	}
}

// Stream invokes the agent in the background and yields transient model
// deltas, committed message entries, and the final result. Deltas exist only
// for work executed by this Agent process; replayed memoized work is still
// represented by its persistent message entries. After the thread is
// assigned, a terminal error accompanies a result with its thread ID.
func (a *Agent) Stream(ctx context.Context, thread string, in Input) iter.Seq2[Event, error] {
	return a.stream(ctx, thread, false, 0, func(ctx context.Context, thread string) (*Result, error) {
		return a.Invoke(ctx, thread, in)
	})
}

// StreamFrom is Stream plus persistent message events after the thread-log
// sequence from. Transient deltas are not replayed.
func (a *Agent) StreamFrom(ctx context.Context, thread string, in Input, from int64) iter.Seq2[Event, error] {
	return a.stream(ctx, thread, true, from, func(ctx context.Context, thread string) (*Result, error) {
		return a.Invoke(ctx, thread, in)
	})
}

// ResumeStream resumes a paused thread in the background and yields the
// same event stream as Stream.
func (a *Agent) ResumeStream(ctx context.Context, thread string, answers map[string]any) iter.Seq2[Event, error] {
	return a.stream(ctx, thread, false, 0, func(ctx context.Context, thread string) (*Result, error) {
		return a.Resume(ctx, thread, answers)
	})
}

// ResumeStreamFrom is ResumeStream plus persistent message events after the
// thread-log sequence from. Transient deltas are not replayed.
func (a *Agent) ResumeStreamFrom(ctx context.Context, thread string, answers map[string]any, from int64) iter.Seq2[Event, error] {
	return a.stream(ctx, thread, true, from, func(ctx context.Context, thread string) (*Result, error) {
		return a.Resume(ctx, thread, answers)
	})
}

func (a *Agent) stream(ctx context.Context, thread string, useFrom bool, from int64, invoke func(context.Context, string) (*Result, error)) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		var err error
		thread, err = a.ensureThread(ctx, thread)
		if err != nil {
			yield(Event{}, err)
			return
		}
		ctx, usage := contextWithStreamInvocationUsage(ctx)
		finish := func(res *Result, err error) {
			if res == nil {
				res = &Result{Thread: thread}
			}
			if res.Usage == nil {
				// Some cancellation paths abandon the durable invocation before its
				// normal Result envelope exists. The shared accumulator still knows
				// about every model call that completed in this process, so attach
				// that snapshot rather than making the interrupted work look free.
				res.Usage = usage.snapshot()
			}
			yield(Event{Kind: EventResult, Agent: a.cfg.Name, Result: res}, err)
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		// The shared invocation accumulator is installed before finish above so
		// cancellation can still expose completed model usage when Invoke is
		// still unwinding a tool after the terminal stream event.
		deltas, unsubscribe := a.events.subscribe(thread)
		defer unsubscribe()
		h, err := a.store.Open(ctx, thread, log.ReadOnly)
		if err != nil {
			finish(nil, err)
			return
		}
		defer h.Close()
		next := h.Len()
		if useFrom {
			next = from + 1
			if next < 0 {
				next = 0
			}
		}
		type outcome struct {
			res *Result
			err error
		}
		done := make(chan outcome, 1)
		go func() {
			res, err := invoke(ctx, thread)
			done <- outcome{res, err}
		}()

		persistent := func() bool {
			for {
				es, err := h.Read(ctx, next, 128)
				if err != nil {
					finish(nil, err)
					return false
				}
				if len(es) == 0 {
					return true
				}
				next += int64(len(es))
				for _, e := range es {
					if e.Type != log.Message.Name() {
						continue
					}
					m, err := log.Message.Decode(e)
					if err != nil {
						finish(nil, err)
						return false
					}
					cp := m
					if !yield(Event{Kind: EventMessage, Agent: a.cfg.Name, Seq: e.Seq, Message: &cp}, nil) {
						return false
					}
				}
			}
		}
		drainDeltas := func() bool {
			for {
				select {
				case ev, ok := <-deltas:
					if !ok {
						return true
					}
					if !yield(ev, nil) {
						return false
					}
				default:
					return true
				}
			}
		}
		for {
			if !persistent() || !drainDeltas() {
				return
			}
			select {
			case ev, ok := <-deltas:
				if !ok {
					continue
				}
				if !yield(ev, nil) {
					return
				}
			case out := <-done:
				if !persistent() || !drainDeltas() {
					return
				}
				finish(out.res, out.err)
				return
			case <-ctx.Done():
				select {
				case out := <-done:
					finish(out.res, out.err)
				case <-time.After(100 * time.Millisecond):
					// Do not wait indefinitely for a tool that ignores cancellation,
					// but do not erase completed model work either. The snapshot only
					// includes calls that finished before this cancellation boundary;
					// a still-running model call is excluded because its provider
					// outcome is not yet known.
					finish(&Result{Thread: thread, Usage: usage.snapshot()}, ctx.Err())
				}
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func (a *Agent) publishModelDelta(ctx context.Context, ev model.StreamEvent) {
	if state, ok := ctx.Value(modelStreamStateKey{}).(*modelStreamState); ok {
		state.started = true
	}
	thread, _ := ctx.Value(threadContextKey{}).(string)
	if thread == "" {
		return
	}
	a.events.publish(thread, Event{Kind: EventKind(ev.Type), Agent: a.cfg.Name, Index: ev.Index, Delta: ev.Delta, Text: ev.Delta, ToolCallID: ev.ToolCallID, ToolName: ev.ToolName})
	if info, ok := ctx.Value(modelCallbackKey{}).(RunInfo); ok && len(a.cfg.Callbacks.Handlers) != 0 {
		a.callbackStream(ctx, info, callbackCopy(ev))
	}
}

// Forward republishes a child agent event through the current agent's stream.
// The event is copied and its Agent field is preserved when already set, so a
// chain of nested agents keeps the innermost producer's name.
func Forward(ctx context.Context, ev Event) {
	sink, ok := ctx.Value(eventContextKey{}).(eventSink)
	if !ok {
		return
	}
	if ev.Agent == "" {
		ev.Agent = sink.agent.cfg.Name
	}
	if ev.Message != nil {
		m := *ev.Message
		m.Content = append([]schema.Block(nil), m.Content...)
		ev.Message = &m
	}
	if ev.Tool != nil {
		t := *ev.Tool
		t.Input = append(json.RawMessage(nil), t.Input...)
		ev.Tool = &t
	}
	ev.Custom = append(json.RawMessage(nil), ev.Custom...)
	sink.agent.events.publish(sink.thread, ev)
}
