package agentkit

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"net/http"
	"time"

	"github.com/threads3/threads3/kernel/inspect"
)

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

// StreamText streams only the assistant's output text deltas for prompt
// on thread ("" = a new thread). If the run pauses for an interrupt, the
// iterator yields ErrInterrupted.
func (a *Agent) StreamText(ctx context.Context, thread, prompt string, opts ...InvokeOption) iter.Seq2[string, error] {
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

// InspectHandler returns the local debugger UI and JSON API handler
// (kernel/inspect) wired to this agent's graph and, when configured with
// a ModelLog implementing inspect.ModelLog (such as NewModelLog), its
// Model I/O tab. Mount on a local, trusted address only.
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
	return inspect.Handler(a.r, o)
}

// ServeInspector serves the local debugger UI on addr ("" = "127.0.0.1:7433")
// until ctx is cancelled. Mount on a loopback address only.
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
