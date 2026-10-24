package model

import (
	"errors"
	"io"
	"testing"

	"github.com/threads3/framework/schema"
)

// fakeStream replays events then a terminal error.
type fakeStream struct {
	events  []StreamEvent
	err     error
	pos     int
	errDone bool
	closed  bool
}

func (f *fakeStream) Recv() (StreamEvent, error) {
	if f.pos < len(f.events) {
		ev := f.events[f.pos]
		f.pos++
		return ev, nil
	}
	if f.err != nil && !f.errDone {
		f.errDone = true
		return StreamEvent{}, f.err
	}
	return StreamEvent{}, io.EOF
}

func (f *fakeStream) Close() error { f.closed = true; return nil }

func TestCollectHappy(t *testing.T) {
	msg := &schema.Message{ID: "m1", Role: schema.RoleAssistant,
		Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}
	fs := &fakeStream{events: []StreamEvent{
		{Type: EventTextDelta, Delta: "h"},
		{Type: EventTextDelta, Delta: "i"},
		{Type: EventMessageDone, Message: msg},
	}}
	var deltas []StreamEvent
	got, err := Collect(fs, func(e StreamEvent) { deltas = append(deltas, e) })
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got != msg {
		t.Fatal("did not return done message")
	}
	if len(deltas) != 2 || deltas[0].Delta != "h" || deltas[1].Delta != "i" {
		t.Fatalf("deltas = %+v", deltas)
	}
	if !fs.closed {
		t.Fatal("stream not closed")
	}
}

func TestCollectStreamError(t *testing.T) {
	boom := schema.Errorf(schema.CodeProviderUnavailable, "cut")
	fs := &fakeStream{
		events: []StreamEvent{{Type: EventTextDelta, Delta: "partial"}},
		err:    boom,
	}
	_, err := Collect(fs, nil)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

func TestCollectNoDone(t *testing.T) {
	fs := &fakeStream{events: []StreamEvent{
		{Type: EventTextDelta, Delta: "lost"},
	}}
	_, err := Collect(fs, nil)
	if code := schema.CodeOf(err); code != schema.CodeProviderUnavailable {
		t.Fatalf("code = %v", code)
	}
}

func TestCollectDoneWithoutMessage(t *testing.T) {
	fs := &fakeStream{events: []StreamEvent{
		{Type: EventMessageDone},
	}}
	_, err := Collect(fs, nil)
	if schema.CodeOf(err) != schema.CodeInvalidOutput {
		t.Fatalf("code = %v", schema.CodeOf(err))
	}
}
