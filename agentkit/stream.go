package agentkit

import (
	"iter"
	"slices"
	"sync"

	"github.com/threads3/framework/schema"
)

// Only keeps the events of the given kinds (errors always pass), e.g.
// Only(a.Stream(...), EventText) for a token stream.
func Only(stream iter.Seq2[Event, error], kinds ...EventKind) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		for ev, err := range stream {
			if err == nil && !slices.Contains(kinds, ev.Kind) {
				continue
			}
			if !yield(ev, err) || err != nil {
				return
			}
		}
	}
}

// StreamedToolCall is a tool call proposed in a streamed assistant message.
type StreamedToolCall struct {
	Agent string
	Path  []string
	Tasks []string
	Call  schema.Block // a tool_use block
}

// ToolCalls yields the tool calls of the streamed assistant messages (the
// main agent's and its sub-agents', with their path).
func ToolCalls(stream iter.Seq2[Event, error]) iter.Seq2[StreamedToolCall, error] {
	return func(yield func(StreamedToolCall, error) bool) {
		for ev, err := range stream {
			if err != nil {
				yield(StreamedToolCall{}, err)
				return
			}
			if ev.Kind != EventMessage || ev.Message == nil || ev.Message.Role != schema.RoleAssistant {
				continue
			}
			for _, b := range ev.Message.Content {
				if b.Type == schema.BlockToolUse {
					if !yield(StreamedToolCall{Agent: ev.Agent, Path: ev.Path, Tasks: ev.Tasks, Call: b}, nil) {
						return
					}
				}
			}
		}
	}
}

// StreamItem is one event (or the error that ended the stream).
type StreamItem struct {
	Event Event
	Err   error
}

// Tee runs stream once and delivers every item to n consumers, each on
// its own channel (buffer items each), so a UI can render text, tool calls
// and sub-agent progress concurrently. A slow consumer slows the stream
// (backpressure); channels close when the stream ends.
func Tee(stream iter.Seq2[Event, error], n, buffer int) []<-chan StreamItem {
	chs := make([]chan StreamItem, n)
	out := make([]<-chan StreamItem, n)
	for i := range chs {
		chs[i] = make(chan StreamItem, buffer)
		out[i] = chs[i]
	}
	var once sync.Once
	go once.Do(func() {
		defer func() {
			for _, c := range chs {
				close(c)
			}
		}()
		for ev, err := range stream {
			for _, c := range chs {
				c <- StreamItem{Event: ev, Err: err}
			}
			if err != nil {
				return
			}
		}
	})
	return out
}
