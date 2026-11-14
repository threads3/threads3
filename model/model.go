// Package model defines the provider-agnostic streaming interface every
// model adapter implements.
package model

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"

	"github.com/threads3/framework/schema"
)

// Info identifies a model endpoint.
type Info struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
}

// Capabilities describes what a model supports.
type Capabilities struct {
	Tools         bool `json:"tools"`
	ParallelTools bool `json:"parallel_tools"`
	Thinking      bool `json:"thinking"`
	Images        bool `json:"images"`
	// Documents: PDF document blocks are sent natively (else adapters
	// replace them with a short note).
	Documents bool `json:"documents,omitempty"`
	// Audio / Video: audio and video blocks are sent natively (else they
	// become a note).
	Audio      bool `json:"audio,omitempty"`
	Video      bool `json:"video,omitempty"`
	MaxContext int  `json:"max_context"`
	MaxOutput  int  `json:"max_output"`
	// StructuredOutput: the provider constrains a reply to a JSON Schema
	// (Request.ResponseFormat) — LangChain's ProviderStrategy.
	StructuredOutput bool `json:"structured_output,omitempty"`
}

// Model is a streaming conversational model.
type Model interface {
	Info() Info
	Capabilities() Capabilities
	Stream(ctx context.Context, req *Request) (Stream, error)
}

// TokenEstimator is an optional Model capability: the model's own count
// of a request's input tokens (its tokenizer). Context management
// (summarization, clearing, argument truncation) uses it instead of the
// built-in estimate. Wrap a model to add one.
type TokenEstimator interface {
	EstimateTokens(req *Request) int64
}

// ToolDef advertises a tool to the model.
type ToolDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// Thinking configures extended reasoning.
type Thinking struct {
	BudgetTokens int    `json:"budget_tokens,omitempty"` // anthropic budget_tokens
	Effort       string `json:"effort,omitempty"`        // openai reasoning_effort
}

// Request is a single model invocation.
type Request struct {
	System          string
	Messages        []schema.Message
	Tools           []ToolDef
	ToolChoice      string // "" | auto | none | required | <tool name>
	MaxOutputTokens int
	Temperature     *float64
	TopP            *float64
	// Stop sequences end the reply when generated (provider limits apply).
	Stop     []string
	Thinking *Thinking
	// Options carries provider-specific settings. Keys are namespaced,
	// e.g. "anthropic.metadata".
	Options map[string]json.RawMessage
	// ResponseFormat asks a StructuredOutput model for a reply that is JSON
	// matching Schema (nil: free text).
	ResponseFormat *ResponseFormat
}

// ResponseFormat is a JSON-schema-constrained reply.
type ResponseFormat struct {
	Name   string
	Schema json.RawMessage
}

// Stream event types.
const (
	EventTextDelta     = "text_delta"
	EventThinkingDelta = "thinking_delta"
	EventToolCallDelta = "tool_call_delta"
	EventMessageDone   = "message_done"
)

// StreamEvent is one increment of a streaming response. Only message_done
// carries Message, which is the authoritative complete message; a tool_use
// block is only valid once delivered inside message_done.
type StreamEvent struct {
	Type       string // text_delta | thinking_delta | tool_call_delta | message_done
	Index      int    // content block index
	Delta      string
	ToolCallID string
	ToolName   string
	Message    *schema.Message // message_done only
}

// Stream yields response increments. Recv returns io.EOF once the stream is
// fully consumed.
type Stream interface {
	Recv() (StreamEvent, error)
	Close() error
}

// Collect drains s, forwarding every delta event to onDelta (if non-nil) and
// returning the authoritative message from message_done. A stream that ends
// without message_done is an error; already-received deltas are discarded.
func Collect(s Stream, onDelta func(StreamEvent)) (*schema.Message, error) {
	defer s.Close()
	for {
		ev, err := s.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if ev.Type == EventMessageDone {
			if ev.Message == nil {
				return nil, schema.Errorf(schema.CodeInvalidOutput, "message_done without message")
			}
			return ev.Message, nil
		}
		if onDelta != nil {
			onDelta(ev)
		}
	}
	return nil, schema.Errorf(schema.CodeProviderUnavailable, "stream ended without message_done")
}

// Accepts reports whether the model takes a media block natively.
func (c Capabilities) Accepts(t schema.BlockType) bool {
	switch t {
	case schema.BlockImage:
		return c.Images
	case schema.BlockDocument:
		return c.Documents
	case schema.BlockAudio:
		return c.Audio
	case schema.BlockVideo:
		return c.Video
	}
	return true
}

// Same reports whether a and b represent the same model value without
// panicking when a concrete implementation holds uncomparable fields.
func Same(a, b Model) bool {
	if a == nil || b == nil {
		return a == b
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb {
		return false
	}
	if ta.Comparable() {
		return a == b
	}
	return reflect.DeepEqual(a, b)
}
