// Package fake provides a scripted model.Model for tests and cookbooks:
// each Stream call consumes one Step, which replays a canned response, an
// error, or a cut-off (deltas followed by a retryable error).
package fake

import (
	"context"
	"io"
	"sync"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// argChunk is the fragment size used when replaying tool_use input as
// tool_call_delta events, exercising delta accumulation in callers.
const argChunk = 16

// Step scripts one Stream invocation. Exactly one of the forms applies:
//
//	Message set: the message is decomposed into delta events followed by
//	    message_done.
//	Err set: every Recv after Deltas fails with Err.
//	Deltas + Err: a cut-off — the listed deltas are emitted, then Err
//	    (usually a retryable provider_unavailable).
type Step struct {
	Message *schema.Message
	Deltas  []model.StreamEvent
	Err     error
}

// Config configures a fake Model.
type Config struct {
	// Info defaults to {"fake", "fake"}.
	Info model.Info
	// Capabilities is reported verbatim.
	Capabilities model.Capabilities
	// Steps are consumed in order, one per Stream call.
	Steps []Step
}

// Model is a scripted model.Model. It is safe for concurrent use.
type Model struct {
	cfg Config

	mu    sync.Mutex
	steps []Step
	reqs  []*model.Request
}

// New returns a fake Model.
func New(cfg Config) *Model {
	if cfg.Info == (model.Info{}) {
		cfg.Info = model.Info{Provider: "fake", Model: "fake"}
	}
	return &Model{cfg: cfg, steps: append([]Step(nil), cfg.Steps...)}
}

// Info returns the configured identity.
func (m *Model) Info() model.Info { return m.cfg.Info }

// Capabilities returns the configured capabilities.
func (m *Model) Capabilities() model.Capabilities { return m.cfg.Capabilities }

// Requests returns every request passed to Stream, in order.
func (m *Model) Requests() []*model.Request {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*model.Request(nil), m.reqs...)
}

// Stream records req and replays the next scripted step.
func (m *Model) Stream(_ context.Context, req *model.Request) (model.Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reqs = append(m.reqs, req)
	if len(m.steps) == 0 {
		return nil, schema.Errorf(schema.CodeInternal, "fake: no scripted step left")
	}
	step := m.steps[0]
	m.steps = m.steps[1:]
	return &stream{events: stepEvents(step), err: step.Err}, nil
}

// stepEvents expands a step into the StreamEvents it yields. When
// step.Message is set, its blocks are decomposed into deltas followed by
// message_done; otherwise step.Deltas is used verbatim.
func stepEvents(step Step) []model.StreamEvent {
	if step.Message == nil {
		return append([]model.StreamEvent(nil), step.Deltas...)
	}
	msg := step.Message
	var events []model.StreamEvent
	for i, b := range msg.Content {
		switch b.Type {
		case schema.BlockText:
			events = append(events, model.StreamEvent{
				Type: model.EventTextDelta, Index: i, Delta: b.Text})
		case schema.BlockThinking:
			events = append(events, model.StreamEvent{
				Type: model.EventThinkingDelta, Index: i, Delta: b.Thinking})
		case schema.BlockToolUse:
			events = append(events, model.StreamEvent{
				Type: model.EventToolCallDelta, Index: i,
				ToolCallID: b.ToolCallID, ToolName: b.ToolName})
			args := string(b.Input)
			for len(args) > 0 {
				n := min(argChunk, len(args))
				events = append(events, model.StreamEvent{
					Type: model.EventToolCallDelta, Index: i,
					ToolCallID: b.ToolCallID, ToolName: b.ToolName,
					Delta: args[:n]})
				args = args[n:]
			}
		}
	}
	events = append(events, model.StreamEvent{
		Type: model.EventMessageDone, Message: msg})
	return events
}

type stream struct {
	events []model.StreamEvent
	err    error
	pos    int
	errHit bool
}

// Recv replays scripted events, then the scripted error or io.EOF.
func (s *stream) Recv() (model.StreamEvent, error) {
	if s.pos < len(s.events) {
		ev := s.events[s.pos]
		s.pos++
		return ev, nil
	}
	if s.err != nil && !s.errHit {
		s.errHit = true
		return model.StreamEvent{}, s.err
	}
	return model.StreamEvent{}, io.EOF
}

// Close is a no-op.
func (s *stream) Close() error { return nil }
