// Package modeltest checks model.Model implementations against the stream
// contract agents rely on. Use Stream in an adapter's tests (against a
// recorded or fake provider) instead of model.Collect:
//
//	msg, deltas := modeltest.Stream(t, client, req)
//
// The contract: Info names provider and model; a stream sends deltas
// (text_delta, thinking_delta, tool_call_delta) and then exactly one
// message_done carrying the complete assistant message, after which Recv
// returns io.EOF; the streamed text and thinking add up to the message's;
// tool_use blocks have a call id, a tool name and a JSON object input, and
// the message then stops with tool_use; usage is never negative; Close
// may be called more than once.
package modeltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Stream sends req to m, checks the reply against the contract (t fails
// on violations) and returns the message and the deltas before it.
func Stream(t testing.TB, m model.Model, req *model.Request) (*schema.Message, []model.StreamEvent) {
	t.Helper()
	msg, deltas, problems, err := Run(context.Background(), m, req)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for _, p := range problems {
		t.Errorf("model contract: %s", p)
	}
	return msg, deltas
}

// Run is Stream without a testing.TB: the reply, its deltas and the
// contract violations; err is the model's own failure.
func Run(ctx context.Context, m model.Model, req *model.Request) (*schema.Message, []model.StreamEvent, []string, error) {
	var problems []string
	if info := m.Info(); info.Provider == "" || info.Model == "" {
		problems = append(problems, fmt.Sprintf("Info() = %+v: provider and model must be set", info))
	}
	s, err := m.Stream(ctx, req)
	if err != nil {
		return nil, nil, problems, err
	}
	var deltas []model.StreamEvent
	var msg *schema.Message
	for msg == nil {
		ev, err := s.Recv()
		if errors.Is(err, io.EOF) {
			problems = append(problems, "the stream ended without message_done")
			break
		}
		if err != nil {
			closeTwice(s, &problems)
			return nil, deltas, problems, err
		}
		switch ev.Type {
		case model.EventTextDelta, model.EventThinkingDelta, model.EventToolCallDelta:
			deltas = append(deltas, ev)
		case model.EventMessageDone:
			if ev.Message == nil {
				problems = append(problems, "message_done without a message")
				msg = &schema.Message{}
			} else {
				msg = ev.Message
			}
		default:
			problems = append(problems, fmt.Sprintf("unknown event type %q", ev.Type))
		}
	}
	if msg != nil {
		problems = append(problems, afterDone(s)...)
		problems = append(problems, Check(deltas, msg)...)
	}
	closeTwice(s, &problems)
	return msg, deltas, problems, nil
}

// Check reports how a reply (its deltas, then the message) breaks the
// contract.
func Check(deltas []model.StreamEvent, msg *schema.Message) []string {
	var problems []string
	if msg.Role != schema.RoleAssistant {
		problems = append(problems, fmt.Sprintf("message role %q, want assistant", msg.Role))
	}
	if msg.StopReason == "" {
		problems = append(problems, "message without a stop_reason")
	}
	var text, thinking, streamedText, streamedThinking strings.Builder
	calls := 0
	for i, b := range msg.Content {
		switch b.Type {
		case schema.BlockText:
			text.WriteString(b.Text)
		case schema.BlockThinking:
			thinking.WriteString(b.Thinking)
		case schema.BlockToolUse:
			calls++
			if b.ToolCallID == "" || b.ToolName == "" {
				problems = append(problems, fmt.Sprintf("tool_use block %d without call id or tool name", i))
			}
			var obj map[string]any
			if len(b.Input) > 0 && json.Unmarshal(b.Input, &obj) != nil {
				problems = append(problems, fmt.Sprintf("tool_use block %d input is not a JSON object: %s", i, b.Input))
			}
		}
	}
	for _, d := range deltas {
		switch d.Type {
		case model.EventTextDelta:
			streamedText.WriteString(d.Delta)
		case model.EventThinkingDelta:
			streamedThinking.WriteString(d.Delta)
		}
	}
	if streamedText.Len() > 0 && streamedText.String() != text.String() {
		problems = append(problems, fmt.Sprintf("streamed text %q differs from the message's %q", streamedText.String(), text.String()))
	}
	if streamedThinking.Len() > 0 && streamedThinking.String() != thinking.String() {
		problems = append(problems, fmt.Sprintf("streamed thinking %q differs from the message's %q", streamedThinking.String(), thinking.String()))
	}
	if calls > 0 && msg.StopReason != schema.StopToolUse {
		problems = append(problems, fmt.Sprintf("a reply with tool calls stops with %q, want tool_use", msg.StopReason))
	}
	if u := msg.Usage; u != nil && (u.InputTokens < 0 || u.OutputTokens < 0 || u.CacheReadTokens < 0 || u.CacheWriteTokens < 0 || u.ReasoningTokens < 0) {
		problems = append(problems, fmt.Sprintf("negative usage %+v", *u))
	}
	return problems
}

// afterDone: once message_done is out, Recv reports io.EOF (promptly).
func afterDone(s model.Stream) []string {
	done := make(chan error, 1)
	go func() {
		_, err := s.Recv()
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, io.EOF) {
			return []string{fmt.Sprintf("Recv after message_done = %v, want io.EOF", err)}
		}
		return nil
	case <-time.After(5 * time.Second):
		return []string{"Recv after message_done blocks"}
	}
}

func closeTwice(s model.Stream, problems *[]string) {
	defer func() {
		if r := recover(); r != nil {
			*problems = append(*problems, fmt.Sprintf("Close panicked: %v", r))
		}
	}()
	_ = s.Close()
	_ = s.Close()
}
