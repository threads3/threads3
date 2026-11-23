package tool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type userError struct{ msg string }

func (e *userError) Error() string { return e.msg }

// UserError returns a business/input error meant to be reported back to
// the model as an IsError tool result (so the model can recover or retry
// with corrected arguments) rather than failing the tool call as an
// infrastructure error.
func UserError(format string, args ...any) error {
	return &userError{msg: fmt.Sprintf(format, args...)}
}

// Option customizes a Spec built by New, ReadOnly, Write or External.
type Option func(*Spec)

// WithVersion sets Spec.Version (default "1").
func WithVersion(v string) Option { return func(s *Spec) { s.Version = v } }

// WithEffect sets Spec.Effect.
func WithEffect(e Effect) Option { return func(s *Spec) { s.Effect = e } }

// WithIdempotent marks the tool safe to retry under the same idempotency key.
func WithIdempotent() Option { return func(s *Spec) { s.Idempotent = true } }

// WithTimeout bounds a single execution (NoTimeout opts out).
func WithTimeout(d time.Duration) Option { return func(s *Spec) { s.Timeout = d } }

// WithClassify sets Spec.Classify for fine-grained policy classes.
func WithClassify(fn func(json.RawMessage) string) Option { return func(s *Spec) { s.Classify = fn } }

// WithDeferLoading hides the tool until discovered by tool_search.
func WithDeferLoading() Option { return func(s *Spec) { s.DeferLoading = true } }

// New builds a typed Tool with minimal boilerplate:
//
//   - Input schema is derived from struct In (same rules as Typed).
//   - Spec defaults to Version "1" and EffectReadOnly (override via Option).
//   - Out may be string (returned as plain text), Result (returned verbatim),
//     or any JSON-marshalable Go value (encoded as JSON text).
//   - Returning UserError(...) produces an IsError Result for the model;
//     other errors are returned as infrastructure errors.
//   - Invocation metadata is available via CallFrom(ctx).
func New[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...Option) Tool {
	sp := Spec{
		Name:        name,
		Version:     "1",
		Description: description,
		Effect:      EffectReadOnly,
	}
	for _, o := range opts {
		if o != nil {
			o(&sp)
		}
	}
	return Typed(sp, func(ctx context.Context, c Call, in In) (Result, error) {
		ctx = WithCall(ctx, c)
		out, err := fn(ctx, in)
		if err != nil {
			var ue *userError
			if errors.As(err, &ue) {
				return TextResult(ue.msg, true), nil
			}
			return Result{}, err
		}
		return formatOutput(out)
	})
}

// ReadOnly builds a read-only typed Tool (EffectReadOnly).
func ReadOnly[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...Option) Tool {
	return New(name, description, fn, append([]Option{WithEffect(EffectReadOnly)}, opts...)...)
}

// Write builds a workspace-writing typed Tool (EffectWorkspaceWrite).
func Write[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...Option) Tool {
	return New(name, description, fn, append([]Option{WithEffect(EffectWorkspaceWrite)}, opts...)...)
}

// External builds an external-side-effect typed Tool (EffectExternalWrite).
// External tools are guarded against duplicate execution across crashes
// unless WithIdempotent is set.
func External[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...Option) Tool {
	return New(name, description, fn, append([]Option{WithEffect(EffectExternalWrite)}, opts...)...)
}

// NoArgs builds a typed Tool that takes no arguments (empty JSON object
// schema), avoiding empty struct{} parameter boilerplate. Defaults to
// EffectReadOnly (override via WithEffect / WithTimeout / ...).
func NoArgs[Out any](name, description string, fn func(ctx context.Context) (Out, error), opts ...Option) Tool {
	return New(name, description, func(ctx context.Context, _ struct{}) (Out, error) {
		return fn(ctx)
	}, opts...)
}

func formatOutput(v any) (Result, error) {
	switch x := v.(type) {
	case Result:
		return x, nil
	case string:
		return TextResult(x, false), nil
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return Result{}, fmt.Errorf("tool: encode output: %w", err)
		}
		return TextResult(string(b), false), nil
	}
}
