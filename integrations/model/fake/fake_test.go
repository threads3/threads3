package fake

import (
	"context"
	"io"
	"testing"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

func TestMessageStep(t *testing.T) {
	reply := &schema.Message{
		ID:   "m1",
		Role: schema.RoleAssistant,
		Content: []schema.Block{
			{Type: schema.BlockText, Text: "hi"},
			{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "f",
				Input: []byte(`{"x":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)},
		},
		StopReason: schema.StopToolUse,
		Usage:      &schema.Usage{InputTokens: 1, OutputTokens: 2, Known: true},
	}
	m := New(Config{Steps: []Step{{Message: reply}}})
	st, err := m.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var deltas []model.StreamEvent
	got, err := model.Collect(st, func(e model.StreamEvent) {
		deltas = append(deltas, e)
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got != reply {
		t.Fatal("wrong message")
	}
	// text delta + tool start + 2 arg chunks (40-byte input at 16/chunk) +
	// done not included in deltas.
	var toolArgs int
	for _, d := range deltas {
		if d.Type == model.EventToolCallDelta && d.Delta != "" {
			toolArgs++
		}
	}
	if toolArgs != 3 {
		t.Fatalf("tool arg chunks = %d", toolArgs)
	}
}

func TestErrorStep(t *testing.T) {
	want := schema.Errorf(schema.CodeProviderUnavailable, "dead")
	m := New(Config{Steps: []Step{{Err: want}}})
	st, err := m.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_, err = model.Collect(st, nil)
	if err != want {
		t.Fatalf("err = %v", err)
	}
}

func TestCutoffStep(t *testing.T) {
	cut := schema.Errorf(schema.CodeProviderUnavailable, "reset")
	m := New(Config{Steps: []Step{{
		Deltas: []model.StreamEvent{
			{Type: model.EventToolCallDelta, ToolCallID: "c1", ToolName: "f", Delta: `{"x`},
		},
		Err: cut,
	}}})
	st, err := m.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	ev, err := st.Recv()
	if err != nil || ev.Type != model.EventToolCallDelta {
		t.Fatalf("first = %v %v", ev, err)
	}
	_, err = st.Recv()
	if err != cut {
		t.Fatalf("err = %v", err)
	}
	if _, err = st.Recv(); err != io.EOF {
		t.Fatalf("post-error = %v", err)
	}
}

func TestRequestsRecorded(t *testing.T) {
	m := New(Config{Steps: []Step{
		{Err: schema.Errorf(schema.CodeInternal, "x")},
		{Message: &schema.Message{Role: schema.RoleAssistant}},
	}})
	for i := 0; i < 2; i++ {
		if _, err := m.Stream(context.Background(), &model.Request{MaxOutputTokens: i}); err != nil {
			t.Fatalf("Stream %d: %v", i, err)
		}
	}
	reqs := m.Requests()
	if len(reqs) != 2 || reqs[1].MaxOutputTokens != 1 {
		t.Fatalf("reqs = %+v", reqs)
	}
	// Steps exhausted.
	if _, err := m.Stream(context.Background(), &model.Request{}); err == nil {
		t.Fatal("expected error after steps exhausted")
	}
}

func TestCapabilities(t *testing.T) {
	m := New(Config{Capabilities: model.Capabilities{Tools: true, MaxContext: 100}})
	if !m.Capabilities().Tools || m.Capabilities().MaxContext != 100 {
		t.Fatalf("caps = %+v", m.Capabilities())
	}
	if m.Info().Provider != "fake" {
		t.Fatalf("info = %+v", m.Info())
	}
}
