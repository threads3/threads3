package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Input starts or resumes a thread.
type Input = *kernel.Input

// Prompt is new user input.
func Prompt(text string) Input { return kernel.Values(Messages.Set([]schema.Message{UserText(text)})) }

// UserMessages is new input of whole messages (images, documents).
func UserMessages(msgs ...schema.Message) Input {
	msgs = slices.Clone(msgs)
	for i := range msgs {
		// an id lets middleware replace the message later (media offload)
		if msgs[i].ID == "" {
			msgs[i].ID = id.New("msg")
		}
		if msgs[i].CreatedAt.IsZero() {
			msgs[i].CreatedAt = time.Now().UTC()
		}
	}
	return kernel.Values(Messages.Set(msgs))
}

// Resume answers the thread's single pending interrupt.
func Resume(v any) Input { return kernel.Resume(v) }

// ResumeEach answers several pending interrupts by their IDs (see
// Requests / Decide for approvals).
func ResumeEach(vs map[string]any) Input { return kernel.ResumeEach(vs) }

// Continue resumes a thread after a crash or a static pause.
func Continue() Input { return nil }

// Result is the outcome of one Invoke.
type Result struct {
	Thread     string
	Messages   []schema.Message
	Interrupts []kernel.PendingInterrupt
	State      kernel.State
}

// Text is the last assistant message's text.
func (r *Result) Text() string {
	for i := len(r.Messages) - 1; i >= 0; i-- {
		if r.Messages[i].Role == schema.RoleAssistant {
			return TextOf(r.Messages[i])
		}
	}
	return ""
}

// Usage sums the token usage of the thread's assistant replies (Known is
// false when any reply's usage was not reported).
func (r *Result) Usage() schema.Usage {
	u := schema.Usage{Known: true}
	for _, m := range r.Messages {
		if m.Role != schema.RoleAssistant {
			continue
		}
		if m.Usage == nil || !m.Usage.Known {
			u.Known = false
			continue
		}
		u.Add(m.Usage)
	}
	return u
}

// Interrupted reports whether the thread waits for a human.
func (r *Result) Interrupted() bool { return len(r.Interrupts) > 0 }

// ErrNoOutput reports a run that ended without a structured answer.
var ErrNoOutput = errors.New("agentkit: the agent gave no structured answer")

// ErrInterrupted reports a convenience call (Run, StreamText) that paused
// waiting for a human interrupt or approval. Use Invoke / Chat / Stream to
// inspect and resume interrupts.
var ErrInterrupted = errors.New("agentkit: run paused for approval")

// Output decodes the structured answer (WithOutput / WithResponseSchema).
func Output[T any](r *Result) (T, error) {
	var out T
	raw, ok := StructuredResponse.Lookup(r.State)
	if !ok || len(raw) == 0 {
		return out, ErrNoOutput
	}
	return out, json.Unmarshal(raw, &out)
}

// Invoke runs the thread ("" = a new one) to its end or next interrupt.
func (a *Agent) Invoke(ctx context.Context, thread string, in Input, opts ...InvokeOption) (*Result, error) {
	if thread == "" {
		thread = id.New("thread")
	}
	var res *kernel.Result
	var err error
	if a.cfg.sessions != nil {
		res, err = a.sessionRun(ctx, threadConfig(thread, opts), in, nil)
	} else {
		res, err = a.r.Invoke(ctx, threadConfig(thread, opts), in)
	}
	if err == nil {
		a.prune(ctx, thread)
	}
	return a.result(thread, res), err
}

// prune applies WithHistoryLimit (best effort: a failed prune only keeps
// more history).
func (a *Agent) prune(ctx context.Context, thread string) {
	if a.cfg.history <= 0 || a.cfg.sessions != nil {
		return
	}
	if _, ok := a.cfg.saver.(checkpoint.Pruner); ok {
		_, _ = a.r.Prune(context.WithoutCancel(ctx), thread, a.cfg.history)
	}
}

// Run is Invoke on a new thread returning the answer text.
func (a *Agent) Run(ctx context.Context, prompt string, opts ...InvokeOption) (string, error) {
	res, err := a.Invoke(ctx, "", Prompt(prompt), opts...)
	if err != nil {
		return "", err
	}
	if res.Interrupted() {
		return "", fmt.Errorf("%w on thread %s", ErrInterrupted, res.Thread)
	}
	return res.Text(), nil
}

func (a *Agent) result(thread string, res *kernel.Result) *Result {
	if res == nil {
		return &Result{Thread: thread}
	}
	return &Result{Thread: thread, Messages: Messages.Get(res.State), Interrupts: res.Interrupts, State: res.State}
}

// EventKind classifies agent stream events.
type EventKind string

const (
	// EventText / EventThinking carry model output deltas.
	EventText     EventKind = "text"
	EventThinking EventKind = "thinking"
	// EventToolCallDelta carries a fragment of a tool call's JSON input as
	// the model writes it (Text = the fragment, ToolCall names the call;
	// providers send the id and name on the first fragment of a block at
	// least, so join fragments by ToolCall.Index). Provisional: the tool_use
	// block of the finished EventMessage is authoritative.
	EventToolCallDelta EventKind = "tool_call_delta"
	// EventToolStart fires right before a tool executes (Tool carries ID,
	// Name and Input).
	EventToolStart EventKind = "tool_start"
	// EventToolResult fires right after a tool finishes (Tool carries ID,
	// Name, Input, Output, IsError and Duration).
	EventToolResult EventKind = "tool_result"
	// EventMessage carries a finished assistant reply or a tool result.
	EventMessage EventKind = "message"
	// EventInterrupt carries the pauses waiting for a human.
	EventInterrupt EventKind = "interrupt"
	// EventCustom carries tool and middleware events.
	EventCustom EventKind = "custom"
	// EventSubagentStart / EventSubagentEnd mark a sub-agent task (Text is
	// its description / final report; Path and Tasks name it).
	EventSubagentStart EventKind = "subagent_start"
	EventSubagentEnd   EventKind = "subagent_end"
)

// Event is one agent stream item.
type Event struct {
	Kind EventKind
	// Agent is the agent that produced the event; Path is the chain of
	// sub-agents below the streamed one (empty = the streamed agent).
	Agent string
	Path  []string
	// Tasks is parallel to Path: the id of each sub-agent task (the call
	// that started it), telling parallel runs of one sub-agent apart.
	Tasks      []string
	Node       string
	Text       string
	Message    *schema.Message
	Interrupts []kernel.PendingInterrupt
	Custom     json.RawMessage
	// ToolCall: EventToolCallDelta only.
	ToolCall *ToolCallDelta
	// Tool: EventToolStart and EventToolResult only.
	Tool *ToolEvent
}

// ToolEvent describes a tool execution lifecycle event (EventToolStart /
// EventToolResult).
type ToolEvent struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input,omitempty"`
	Output   string          `json:"output,omitempty"`
	IsError  bool            `json:"is_error,omitempty"`
	Duration time.Duration   `json:"duration,omitempty"`
}

func toolResultText(res tool.Result) string {
	var parts []string
	for _, b := range res.Content {
		if b.Type == schema.BlockText && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// ToolCallDelta names the tool call an EventToolCallDelta belongs to: the
// content block index of the reply, and the call id / tool name when the
// provider sent them with this fragment.
type ToolCallDelta struct {
	Index int
	ID    string
	Name  string
}

// Stream runs the thread as an iterator of events (the run executes in
// its own goroutine; see kernel.Runnable.Events):
//
//	for ev, err := range a.Stream(ctx, thread, agentkit.Prompt("hi")) {
//		if ev.Kind == agentkit.EventText { fmt.Print(ev.Text) }
//	}
//
// Events forwarded by sub-agents running in parallel arrive interleaved,
// each tagged with its Agent and Path.
func (a *Agent) Stream(ctx context.Context, thread string, in Input, opts ...InvokeOption) iter.Seq2[Event, error] {
	if thread == "" {
		thread = id.New("thread") // a new thread, like Invoke
	}
	return func(yield func(Event, error) bool) {
		events := a.r.Events
		if a.cfg.sessions != nil {
			events = a.sessionEvents
		}
		for ev, err := range events(ctx, threadConfig(thread, opts), in) {
			if err != nil {
				yield(Event{}, err)
				return
			}
			for _, out := range a.convert(ev) {
				if !yield(out, nil) {
					return
				}
			}
		}
		a.prune(ctx, thread)
	}
}

func (a *Agent) convert(ev kernel.Event) []Event {
	switch ev.Kind {
	case kernel.EventCustom:
		var d delta
		if json.Unmarshal(ev.Value, &d) != nil || d.Agent == "" {
			return []Event{{Kind: EventCustom, Agent: a.cfg.name, Node: ev.Node, Custom: ev.Value}}
		}
		out := Event{Kind: EventText, Agent: d.Agent, Path: d.Path, Tasks: d.Tasks, Node: ev.Node, Text: d.Text, Message: d.Message, Tool: d.Tool}
		switch d.Kind {
		case model.EventThinkingDelta:
			out.Kind = EventThinking
		case model.EventToolCallDelta:
			out.Kind, out.ToolCall = EventToolCallDelta, &ToolCallDelta{Index: d.Index, ID: d.ToolCallID, Name: d.ToolName}
		case kindToolStart:
			out.Kind = EventToolStart
		case kindToolResult:
			out.Kind = EventToolResult
		case kindMessage:
			out.Kind = EventMessage
		case kindSubagentStart:
			out.Kind = EventSubagentStart
		case kindSubagentEnd:
			out.Kind = EventSubagentEnd
		}
		return []Event{out}
	case kernel.EventUpdates:
		var out []Event
		for _, w := range ev.Writes {
			if w.Channel != Messages.Name() {
				continue
			}
			var msgs []schema.Message
			if json.Unmarshal(w.Value, &msgs) == nil {
				for i := range msgs {
					out = append(out, Event{Kind: EventMessage, Agent: a.cfg.name, Node: ev.Node, Message: &msgs[i]})
				}
			}
		}
		return out
	case kernel.EventInterrupt:
		return []Event{{Kind: EventInterrupt, Agent: a.cfg.name, Interrupts: ev.Interrupts}}
	}
	return nil
}

// Forward re-emits an event of sub-agent child (text, thinking, messages,
// sub-agent lifecycle) into the stream of the agent whose tool is running
// (LangGraph's subgraph streaming): it arrives with Path = [child,
// …deeper]. Call it from a tool while ranging over the child's Stream;
// other kinds are dropped (the child keeps them in its own thread).
func Forward(ctx context.Context, child string, ev Event) { ForwardTask(ctx, child, "", ev) }

// ForwardTask is Forward naming the task (Event.Tasks) the child runs.
func ForwardTask(ctx context.Context, child, task string, ev Event) {
	d := delta{Agent: ev.Agent, Path: append([]string{child}, ev.Path...), Tasks: append([]string{task}, ev.Tasks...), Text: ev.Text, Message: ev.Message, Tool: ev.Tool}
	switch ev.Kind {
	case EventText:
		d.Kind = model.EventTextDelta
	case EventThinking:
		d.Kind = model.EventThinkingDelta
	case EventToolCallDelta:
		d.Kind = model.EventToolCallDelta
		if tc := ev.ToolCall; tc != nil {
			d.Index, d.ToolCallID, d.ToolName = tc.Index, tc.ID, tc.Name
		}
	case EventToolStart:
		d.Kind = kindToolStart
	case EventToolResult:
		d.Kind = kindToolResult
	case EventMessage:
		d.Kind = kindMessage
	case EventSubagentStart:
		d.Kind = kindSubagentStart
	case EventSubagentEnd:
		d.Kind = kindSubagentEnd
	default:
		return
	}
	kernel.Emit(ctx, d)
}

// SubagentLifecycle streams the start (text = description) or end (text
// = final report) of sub-agent task under child.
func SubagentLifecycle(ctx context.Context, child, task string, end bool, text string) {
	d := delta{Agent: child, Path: []string{child}, Tasks: []string{task}, Kind: kindSubagentStart, Text: text}
	if end {
		d.Kind = kindSubagentEnd
	}
	kernel.Emit(ctx, d)
}

// BatchResult is one Batch item.
type BatchResult struct {
	Result *Result
	Err    error
}

// Batch runs inputs on new threads concurrently, at most concurrency at a
// time (≤ 0 = all at once), and returns their results in input order
// (LangChain's batch). Cancelling ctx stops the runs not yet finished.
func (a *Agent) Batch(ctx context.Context, inputs []Input, concurrency int, opts ...InvokeOption) []BatchResult {
	out := make([]BatchResult, len(inputs))
	if concurrency <= 0 || concurrency > len(inputs) {
		concurrency = len(inputs)
	}
	sem := make(chan struct{}, max(concurrency, 1))
	var wg sync.WaitGroup
	for i, in := range inputs {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				out[i].Err = ctx.Err()
				return
			}
			out[i].Result, out[i].Err = a.Invoke(ctx, "", in, opts...)
		})
	}
	wg.Wait()
	return out
}

// State returns the thread's latest snapshot.
func (a *Agent) State(ctx context.Context, thread string) (*kernel.Snapshot, error) {
	if a.cfg.sessions != nil {
		return a.sessionState(ctx, thread)
	}
	return a.r.GetState(ctx, kernel.Thread(thread))
}

// Graph exposes the compiled kernel graph (history, time travel,
// UpdateState). With WithSessionStore it describes the topology only:
// the threads live in the session store.
func (a *Agent) Graph() *kernel.Runnable { return a.r }

// Mermaid renders the agent's kernel graph (the middleware hook nodes
// included) as a Mermaid flowchart; see kernel.Graph.Mermaid.
func (a *Agent) Mermaid() string { return a.r.Mermaid() }

// Name is the agent's name.
func (a *Agent) Name() string { return a.cfg.name }

// Chain describes the agent's active middleware chain in execution order
// (names, hooks, tools, fail modes, restrictions, digest and lint warnings).
func (a *Agent) Chain() ChainInfo { return DescribeChain(a.cfg.mws) }
