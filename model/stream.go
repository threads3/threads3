package model

import (
	"context"
	"errors"
	"io"

	"github.com/threads3/threads3/schema"
)

// NewStream turns a producer into a Stream, the part of an adapter that
// is the same for every provider: produce runs in its own goroutine,
// sends deltas (text_delta, thinking_delta, tool_call_delta) through emit
// and returns the complete reply, which the stream delivers as
// message_done. A producer error ends the stream with that error. Close —
// or ctx — cancels produce: emit then returns the context's error.
func NewStream(ctx context.Context, produce func(ctx context.Context, emit func(StreamEvent) error) (*schema.Message, error)) Stream {
	ctx, cancel := context.WithCancel(ctx)
	s := &funcStream{ch: make(chan StreamEvent), cancel: cancel}
	emit := func(ev StreamEvent) error {
		if ev.Type == EventMessageDone {
			return errors.New("model.NewStream: return the message instead of emitting message_done")
		}
		select {
		case s.ch <- ev:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	go func() {
		defer close(s.ch)
		msg, err := produce(ctx, emit)
		if err == nil && msg == nil {
			err = schema.Errorf(schema.CodeInvalidOutput, "model.NewStream: the producer returned no message")
		}
		if err != nil {
			s.err = err
			return
		}
		if msg.Role == "" {
			msg.Role = schema.RoleAssistant
		}
		if msg.StopReason == "" {
			msg.StopReason = schema.StopEndTurn
			for _, b := range msg.Content {
				if b.Type == schema.BlockToolUse {
					msg.StopReason = schema.StopToolUse
					break
				}
			}
		}
		select {
		case s.ch <- StreamEvent{Type: EventMessageDone, Message: msg}:
		case <-ctx.Done():
			s.err = ctx.Err()
		}
	}()
	return s
}

type funcStream struct {
	ch     chan StreamEvent
	cancel context.CancelFunc
	err    error // written before ch closes
}

func (s *funcStream) Recv() (StreamEvent, error) {
	if ev, ok := <-s.ch; ok {
		return ev, nil
	}
	if s.err != nil {
		return StreamEvent{}, s.err
	}
	return StreamEvent{}, io.EOF
}

func (s *funcStream) Close() error {
	s.cancel()
	return nil
}

// FromFunc adapts a function answering a request with a complete message
// — a non-streaming API, a local model, a router over other models — to
// Model. The reply's text reaches streaming consumers as one text delta.
func FromFunc(info Info, caps Capabilities, fn func(ctx context.Context, req *Request) (*schema.Message, error)) Model {
	return funcModel{info: info, caps: caps, fn: fn}
}

type funcModel struct {
	info Info
	caps Capabilities
	fn   func(context.Context, *Request) (*schema.Message, error)
}

func (m funcModel) Info() Info                 { return m.info }
func (m funcModel) Capabilities() Capabilities { return m.caps }

func (m funcModel) Stream(ctx context.Context, req *Request) (Stream, error) {
	return NewStream(ctx, func(ctx context.Context, emit func(StreamEvent) error) (*schema.Message, error) {
		msg, err := m.fn(ctx, req)
		if err != nil || msg == nil {
			return msg, err
		}
		for i, b := range msg.Content {
			if b.Type == schema.BlockText && b.Text != "" {
				if err := emit(StreamEvent{Type: EventTextDelta, Index: i, Delta: b.Text}); err != nil {
					return nil, err
				}
			}
		}
		return msg, nil
	}), nil
}
