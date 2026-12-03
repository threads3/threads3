package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/inspect"
	"github.com/threads3/threads3/tool"
)

// Approvals returns the pending approval requests of r keyed by interrupt ID.
// It is a shorthand for Requests(r).
func (r *Result) Approvals() map[string]ApprovalRequest { return Requests(r) }

// RejectAll answers every pending approval request of r with Reject and
// reason (outcome-unknown reconciliation requests stay pending, matching
// ApproveAll).
func RejectAll(r *Result, reason string) Input {
	return Decide(r, func(ApprovalRequest) Decision { return Decision{Type: Reject, Message: reason} })
}

// Chat sends a user prompt on thread ("" = a new thread). It is a
// shorthand for Invoke(ctx, thread, Prompt(prompt), opts...).
func (a *Agent) Chat(ctx context.Context, thread, prompt string, opts ...InvokeOption) (*Result, error) {
	return a.Invoke(ctx, thread, Prompt(prompt), opts...)
}

// StreamChat streams events for a user prompt on thread ("" = a new
// thread). It is a shorthand for Stream(ctx, thread, Prompt(prompt), opts...).
func (a *Agent) StreamChat(ctx context.Context, thread, prompt string, opts ...InvokeOption) iter.Seq2[Event, error] {
	return a.Stream(ctx, thread, Prompt(prompt), opts...)
}

// StreamCollect runs thread ("" = a new thread), forwarding each streamed
// Event to onEvent (when non-nil) and returning the final Result (with
// Thread, Text, Usage, Interrupts and State) without an extra State lookup.
func (a *Agent) StreamCollect(ctx context.Context, thread string, in Input, onEvent func(Event), opts ...InvokeOption) (*Result, error) {
	if thread == "" {
		thread = id.New("thread")
	}
	fn := func(ev kernel.Event) error {
		if onEvent == nil {
			return nil
		}
		for _, out := range a.convert(ev) {
			onEvent(out)
		}
		return nil
	}
	res, err := a.sessionRun(ctx, threadConfig(thread, opts), in, fn)
	return a.result(thread, res), err
}

// StreamChatCollect is StreamCollect for a plain user prompt.
func (a *Agent) StreamChatCollect(ctx context.Context, thread, prompt string, onEvent func(Event), opts ...InvokeOption) (*Result, error) {
	return a.StreamCollect(ctx, thread, Prompt(prompt), onEvent, opts...)
}

// StreamText streams only the assistant's output text deltas for prompt
// on thread ("" = a new thread). If the run pauses for an interrupt, the
// iterator yields ErrInterrupted naming the thread.
func (a *Agent) StreamText(ctx context.Context, thread, prompt string, opts ...InvokeOption) iter.Seq2[string, error] {
	if thread == "" {
		thread = id.New("thread")
	}
	return func(yield func(string, error) bool) {
		for ev, err := range a.Stream(ctx, thread, Prompt(prompt), opts...) {
			if err != nil {
				yield("", err)
				return
			}
			switch ev.Kind {
			case EventText:
				if !yield(ev.Text, nil) {
					return
				}
			case EventInterrupt:
				yield("", fmt.Errorf("%w on thread %s", ErrInterrupted, thread))
				return
			}
		}
	}
}

// Approve approves every pending approval request in res and resumes the
// thread. It is a shorthand for Invoke(ctx, thread, ApproveAll(res), opts...).
func (a *Agent) Approve(ctx context.Context, thread string, res *Result, opts ...InvokeOption) (*Result, error) {
	return a.Invoke(ctx, thread, ApproveAll(res), opts...)
}

// Reject rejects every pending approval request in res with reason and
// resumes the thread. It is a shorthand for Invoke(ctx, thread, RejectAll(res, reason), opts...).
func (a *Agent) Reject(ctx context.Context, thread string, res *Result, reason string, opts ...InvokeOption) (*Result, error) {
	return a.Invoke(ctx, thread, RejectAll(res, reason), opts...)
}

// Decide answers each pending approval request in res using fn and resumes
// the thread. It is a shorthand for Invoke(ctx, thread, Decide(res, fn), opts...).
func (a *Agent) Decide(ctx context.Context, thread string, res *Result, fn func(ApprovalRequest) Decision, opts ...InvokeOption) (*Result, error) {
	return a.Invoke(ctx, thread, Decide(res, fn), opts...)
}

// Thread is a lightweight handle bound to a single thread ID on an Agent,
// avoiding passing the thread ID repeatedly across multi-turn chats,
// streams, approvals and state reads. Safe for concurrent use (same rules
// as Agent).
type Thread struct {
	a  *Agent
	id string
}

// Thread returns a handle bound to threadID ("" generates a new thread ID).
func (a *Agent) Thread(threadID string) *Thread {
	if threadID == "" {
		threadID = id.New("thread")
	}
	return &Thread{a: a, id: threadID}
}

// NewThread returns a handle bound to a freshly generated thread ID.
func (a *Agent) NewThread() *Thread { return a.Thread("") }

// ID returns the thread's identifier.
func (t *Thread) ID() string { return t.id }

// Invoke runs the thread with in.
func (t *Thread) Invoke(ctx context.Context, in Input, opts ...InvokeOption) (*Result, error) {
	return t.a.Invoke(ctx, t.id, in, opts...)
}

// Chat sends a user prompt on the thread.
func (t *Thread) Chat(ctx context.Context, prompt string, opts ...InvokeOption) (*Result, error) {
	return t.a.Chat(ctx, t.id, prompt, opts...)
}

// Stream runs the thread and yields stream events.
func (t *Thread) Stream(ctx context.Context, in Input, opts ...InvokeOption) iter.Seq2[Event, error] {
	return t.a.Stream(ctx, t.id, in, opts...)
}

// StreamChat streams events for a user prompt on the thread.
func (t *Thread) StreamChat(ctx context.Context, prompt string, opts ...InvokeOption) iter.Seq2[Event, error] {
	return t.a.StreamChat(ctx, t.id, prompt, opts...)
}

// StreamText streams assistant text deltas for a user prompt on the thread.
func (t *Thread) StreamText(ctx context.Context, prompt string, opts ...InvokeOption) iter.Seq2[string, error] {
	return t.a.StreamText(ctx, t.id, prompt, opts...)
}

// StreamCollect streams events to onEvent and returns the final Result.
func (t *Thread) StreamCollect(ctx context.Context, in Input, onEvent func(Event), opts ...InvokeOption) (*Result, error) {
	return t.a.StreamCollect(ctx, t.id, in, onEvent, opts...)
}

// StreamChatCollect streams events for prompt to onEvent and returns the final Result.
func (t *Thread) StreamChatCollect(ctx context.Context, prompt string, onEvent func(Event), opts ...InvokeOption) (*Result, error) {
	return t.a.StreamChatCollect(ctx, t.id, prompt, onEvent, opts...)
}

// Approve approves all pending approvals in res and resumes the thread.
func (t *Thread) Approve(ctx context.Context, res *Result, opts ...InvokeOption) (*Result, error) {
	return t.a.Approve(ctx, t.id, res, opts...)
}

// Reject rejects all pending approvals in res with reason and resumes the thread.
func (t *Thread) Reject(ctx context.Context, res *Result, reason string, opts ...InvokeOption) (*Result, error) {
	return t.a.Reject(ctx, t.id, res, reason, opts...)
}

// Decide answers each pending approval request in res via fn and resumes the thread.
func (t *Thread) Decide(ctx context.Context, res *Result, fn func(ApprovalRequest) Decision, opts ...InvokeOption) (*Result, error) {
	return t.a.Decide(ctx, t.id, res, fn, opts...)
}

// Continue resumes the thread after a crash or static pause.
func (t *Thread) Continue(ctx context.Context, opts ...InvokeOption) (*Result, error) {
	return t.a.Invoke(ctx, t.id, Continue(), opts...)
}

// State returns the thread's latest checkpoint snapshot.
func (t *Thread) State(ctx context.Context) (*kernel.Snapshot, error) {
	return t.a.State(ctx, t.id)
}

// WithDebug attaches a compact human-readable trace writer (model calls,
// token counts, latencies, tool calls and clipped inputs/outputs) to w
// (nil defaults to os.Stderr). Intended for local development and debugging.
func WithDebug(w io.Writer) Option {
	if w == nil {
		w = os.Stderr
	}
	return WithMiddleware(&debugMW{w: w})
}

type debugMW struct {
	mu sync.Mutex
	w  io.Writer
}

func (*debugMW) Name() string { return "debug_trace" }

func (d *debugMW) printf(format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	fmt.Fprintf(d.w, format, args...)
}

func (d *debugMW) WrapModelCall(ctx context.Context, req *ModelRequest, next ModelHandler) (*ModelResponse, error) {
	start := time.Now()
	info := req.Model.Info()
	agent := "agent"
	if req.Runtime != nil && req.Runtime.Agent != "" {
		agent = req.Runtime.Agent
	}
	resp, err := next(ctx, req)
	dur := time.Since(start).Round(time.Millisecond)
	if err != nil {
		d.printf("[%s] model %s:%s msgs=%d tools=%d -> ERROR (%s): %v\n",
			agent, info.Provider, info.Model, len(req.Messages), len(req.Tools), dur, err)
		return resp, err
	}
	var inTok, outTok int64
	stop := ""
	if resp != nil && resp.Message != nil {
		stop = string(resp.Message.StopReason)
		if resp.Message.Usage != nil {
			inTok, outTok = resp.Message.Usage.InputTokens, resp.Message.Usage.OutputTokens
		}
	}
	d.printf("[%s] model %s:%s msgs=%d tools=%d -> stop=%s in=%d out=%d (%s)\n",
		agent, info.Provider, info.Model, len(req.Messages), len(req.Tools), stop, inTok, outTok, dur)
	return resp, nil
}

func (d *debugMW) WrapToolCall(ctx context.Context, call *ToolCall, next ToolHandler) (tool.Result, error) {
	start := time.Now()
	agent := "agent"
	if call.Runtime != nil && call.Runtime.Agent != "" {
		agent = call.Runtime.Agent
	}
	inStr := compactClip(call.Input, 120)
	res, err := next(ctx, call)
	dur := time.Since(start).Round(time.Millisecond)
	if err != nil {
		status := "ERROR"
		if kernel.IsInterrupt(err) {
			status = "INTERRUPT"
		}
		d.printf("[%s] tool %s(%s) -> %s (%s): %v\n", agent, call.Name, inStr, status, dur, err)
		return res, err
	}
	status := "ok"
	if res.IsError {
		status = "error"
	}
	outStr := compactClip([]byte(toolResultText(res)), 120)
	d.printf("[%s] tool %s(%s) -> %s (%s): %s\n", agent, call.Name, inStr, status, dur, outStr)
	return res, nil
}

func compactClip(b []byte, maxRunes int) string {
	s := strings.TrimSpace(string(b))
	if json.Valid(b) {
		var dst strings.Builder
		for _, r := range s {
			if r == '\n' || r == '\r' || r == '\t' {
				dst.WriteByte(' ')
				continue
			}
			dst.WriteRune(r)
		}
		s = dst.String()
	} else {
		s = strings.ReplaceAll(strings.ReplaceAll(s, "\n", " "), "\r", " ")
	}
	return clip.Ellipsis(s, maxRunes)
}

// InspectHandler returns the local debugger UI and JSON API handler
// (kernel/inspect) wired to this agent's graph and, when configured with
// a ModelLog implementing inspect.ModelLog (such as NewModelLog), its
// Model I/O tab. Mount on a local, trusted address only.
//
// Agent threads run on session logs, so the checkpoint-backed panes
// (timeline, state diffs, replay & fork) have nothing to open — the
// topology view and the Model I/O tab remain fully functional. The UI
// is complete for kernel state graphs and workflows, whose checkpoints
// are still the model.
func (a *Agent) InspectHandler(opts ...inspect.Options) http.Handler {
	var o inspect.Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.ModelLog == nil {
		if ml, ok := a.cfg.modelLog.(inspect.ModelLog); ok {
			o.ModelLog = ml
		}
	}
	if o.Chain == nil {
		o.Chain = a.Chain()
	}
	return inspect.Handler(a.r, o)
}

// ServeInspector serves the local debugger UI on addr ("" = "127.0.0.1:7433")
// until ctx is cancelled. Mount on a loopback address only. See
// InspectHandler for what the UI can show of a session-log thread.
func (a *Agent) ServeInspector(ctx context.Context, addr string, opts ...inspect.Options) error {
	if addr == "" {
		addr = "127.0.0.1:7433"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: a.InspectHandler(opts...), ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- hs.Serve(ln) }()
	select {
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return hs.Shutdown(sctx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
