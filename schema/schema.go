// Package schema defines the wire-format types shared by every threads3
// component: messages, content blocks, usage accounting, events and the
// canonical error type.
package schema

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Role is the author of a Message. System prompts travel on
// model.Request.System, not as messages.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
)

// BlockType discriminates the payload carried by a Block.
type BlockType string

const (
	BlockText             BlockType = "text"
	BlockImage            BlockType = "image"
	BlockDocument         BlockType = "document"
	BlockAudio            BlockType = "audio"
	BlockVideo            BlockType = "video"
	BlockThinking         BlockType = "thinking"
	BlockRedactedThinking BlockType = "redacted_thinking"
	BlockToolUse          BlockType = "tool_use"
	BlockToolResult       BlockType = "tool_result"
)

// Stop reasons for a completed assistant Message.
const (
	StopEndTurn   = "end_turn"
	StopToolUse   = "tool_use"
	StopMaxTokens = "max_tokens"
	StopSequence  = "stop_sequence"
	StopRefusal   = "refusal"
)

// Synthetic block sources injected by the engine or host.
const (
	SourceInstructions = "instructions"
	SourceMemory       = "memory"
	SourceKnowledge    = "knowledge"
	SourceHandoff      = "handoff"
)

// Taint marks whether content came from a trusted operator/user channel or
// from data the model does not control (tool results, files, web pages or
// sub-agent output). The zero value is trusted for compatibility with logs
// written before taint tracking existed.
type Taint string

const (
	TaintTrusted   Taint = "trusted"
	TaintUntrusted Taint = "untrusted"
)

// Block is a single unit of message content. Which fields are populated
// depends on Type:
//
//	text:              Text
//	image:             MediaType + Data, or URL
//	document:          MediaType (application/pdf) + Data, Name (file name)
//	audio, video:      MediaType + Data, Name (file name)
//	thinking:          Thinking + Signature (Signature must round-trip verbatim)
//	redacted_thinking: Redacted
//	tool_use:          ToolCallID + ToolName + Input
//	tool_result:       ToolCallID + IsError + Content; Input only when middleware
//	                   changed the arguments that reached execution, Source when
//	                   the result was synthesized rather than tool-produced
type Block struct {
	Type BlockType `json:"type"`
	Text string    `json:"text,omitempty"`
	// Source identifies host- or engine-injected synthetic blocks
	// ("instructions", "memory", "knowledge", "handoff"); empty for user
	// and model content.
	Source string `json:"source,omitempty"`
	// Taint is trusted or untrusted; empty means trusted.
	Taint Taint `json:"taint,omitempty"`

	// thinking
	Thinking  string `json:"thinking,omitempty"`
	Signature string `json:"signature,omitempty"`
	Redacted  string `json:"redacted,omitempty"`

	// image
	MediaType string `json:"media_type,omitempty"`
	Data      []byte `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
	Name      string `json:"name,omitempty"` // document file name
	// Ref: the bytes of a large image/document live in the blob store
	// (Data empty in storage; the engine restores them when it reads).
	Ref string `json:"ref,omitempty"`

	// tool_use / tool_result
	ToolCallID string          `json:"tool_call_id,omitempty"`
	ToolName   string          `json:"tool_name,omitempty"`
	Input      json.RawMessage `json:"input,omitempty"`
	IsError    bool            `json:"is_error,omitempty"`
	Content    []Block         `json:"content,omitempty"` // tool_result content

	// ProviderMeta holds provider-specific data that must round-trip but has
	// no generic representation. Keys are namespaced, e.g. "openai.reasoning".
	ProviderMeta map[string]json.RawMessage `json:"provider_meta,omitempty"`
}

// IsInjectedContext reports whether b is a synthetic context block
// (project instructions, memories, or knowledge) injected ahead of user text,
// falling back to legacy XML prefixes for older stored records.
func (b Block) IsInjectedContext() bool {
	switch b.Source {
	case SourceInstructions, SourceMemory, SourceKnowledge:
		return true
	case "":
		if b.Type != BlockText {
			return false
		}
		return strings.HasPrefix(b.Text, "<project_instructions") ||
			strings.HasPrefix(b.Text, "<memories>") ||
			strings.HasPrefix(b.Text, "<knowledge>")
	default:
		return false
	}
}

// TaintBlocks returns a copy of blocks with t applied recursively to every
// block and nested tool-result content.
func TaintBlocks(blocks []Block, t Taint) []Block {
	out := append([]Block(nil), blocks...)
	for i := range out {
		out[i].Taint = t
		if len(out[i].Content) != 0 {
			out[i].Content = TaintBlocks(out[i].Content, t)
		}
	}
	return out
}

// DefaultTaint returns a copy of blocks where only untainted (zero-value)
// blocks receive t; explicit trusted/untrusted metadata is preserved.
func DefaultTaint(blocks []Block, t Taint) []Block {
	out := append([]Block(nil), blocks...)
	for i := range out {
		if out[i].Taint == "" {
			out[i].Taint = t
		}
		if len(out[i].Content) != 0 {
			out[i].Content = DefaultTaint(out[i].Content, t)
		}
	}
	return out
}

// HasUntrusted reports whether any block or nested tool-result content is
// explicitly untrusted.
func HasUntrusted(blocks []Block) bool {
	for _, b := range blocks {
		if b.Taint == TaintUntrusted || HasUntrusted(b.Content) {
			return true
		}
	}
	return false
}

// MessagesUntrusted reports whether any message contains untrusted content.
func MessagesUntrusted(messages []Message) bool {
	for _, m := range messages {
		if HasUntrusted(m.Content) {
			return true
		}
	}
	return false
}

// Message is a single conversational turn.
type Message struct {
	ID         string    `json:"id"`
	Role       Role      `json:"role"`
	Content    []Block   `json:"content"`
	Provider   string    `json:"provider,omitempty"`
	Model      string    `json:"model,omitempty"`
	StopReason string    `json:"stop_reason,omitempty"` // end_turn | tool_use | max_tokens | stop_sequence | refusal
	Usage      *Usage    `json:"usage,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// Usage reports token consumption for a model call. InputTokens is uncached
// input; cache counters are disjoint input classes. Add them when a total
// input count is required. OutputTokens is the full output count, including
// reasoning. ReasoningTokens reports the reasoning subset when available.
type Usage struct {
	InputTokens      int64 `json:"input_tokens"`
	OutputTokens     int64 `json:"output_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64 `json:"cache_write_tokens,omitempty"`
	ReasoningTokens  int64 `json:"reasoning_tokens,omitempty"`
	// Known is false when the provider did not report usage; the counters
	// must then be treated as unknown rather than zero.
	Known bool `json:"known"`
}

// Add folds o into u: the counters are summed and Known stays true only
// while every part was known (nil = a call that reported no usage).
func (u *Usage) Add(o *Usage) {
	if o == nil {
		u.Known = false
		return
	}
	u.InputTokens += o.InputTokens
	u.OutputTokens += o.OutputTokens
	u.CacheReadTokens += o.CacheReadTokens
	u.CacheWriteTokens += o.CacheWriteTokens
	u.ReasoningTokens += o.ReasoningTokens
	u.Known = u.Known && o.Known
}

// Event types emitted by the runtime.
const (
	EventRunCreated       = "run.created"
	EventRunStateChanged  = "run.state_changed"
	EventInputAccepted    = "input.accepted"
	EventInputApplied     = "input.applied"
	EventMessageDelta     = "message.delta"
	EventMessageCompleted = "message.completed"
	// EventModelFallback fires when a model call fails over to a fallback model.
	EventModelFallback = "model.fallback"
	// EventModelIO announces a stored raw provider exchange (modelio.Summary).
	EventModelIO = "model.io"
	// EventMiddlewareApplied records a middleware decision (engine.MiddlewareNote).
	EventMiddlewareApplied = "middleware.applied"
	// EventMiddlewareState persists a middleware state write ({middleware, key, value}).
	EventMiddlewareState = "middleware.state"
	// EventMiddlewareTiming reports a model call's middleware time
	// ({turn, total_ms, slow:[{middleware, hook, ms}]}; only when ≥ 1 ms).
	EventMiddlewareTiming = "middleware.timing"
	// EventMiddlewareChain records, once per run, the middleware chain the
	// run started with (engine.ChainInfo: entries + digest).
	EventMiddlewareChain = "middleware.chain"
	// EventHistoryEdited records a committed middleware HistoryEdit (the
	// folded seq range, the new context start and the summary message).
	EventHistoryEdited = "history.edited"
	// EventOutputNudged fires once when a structured-output run ended on
	// text without calling the final-answer tool (request-only nudge).
	EventOutputNudged  = "output.nudged"
	EventToolProposed  = "tool.proposed"
	EventToolStarted   = "tool.started"
	EventToolCompleted = "tool.completed"
	// EventToolOutput carries a chunk of a running foreground command's output (live view only; the tool result stays authoritative).
	EventToolOutput         = "tool.output"
	EventHookRan            = "hook.ran"
	EventHookError          = "hook.error"
	EventToolUnknown        = "tool.unknown"
	EventApprovalRequested  = "approval.requested"
	EventApprovalResolved   = "approval.resolved"
	EventPlanUpdated        = "plan.updated"
	EventBudgetUpdated      = "budget.updated"
	EventContextCompacting  = "context.compacting"
	EventContextCompacted   = "context.compacted"
	EventChildStarted       = "child.started"
	EventChildCompleted     = "child.completed"
	EventSkillLoaded        = "skill.loaded"
	EventToolReconciled     = "tool.reconciled"
	EventMemoryWritten      = "memory.written"
	EventRunFinished        = "run.finished"
	EventGraphNodeStarted   = "graph.node_started"
	EventGraphNodeCompleted = "graph.node_completed"
	EventGraphInterrupted   = "graph.interrupted"
	// EventProcessKilled is emitted when a user (not the agent) stops a background process.
	EventProcessKilled = "process.killed"
	// EventCustom is a live-only progress event from a tool (tool.Call.Custom).
	EventCustom = "custom"
)

// EventSchemaVersion is the current event envelope version.
const EventSchemaVersion = "1"

// Event is an entry in a run's ordered event log.
type Event struct {
	SchemaVersion string          `json:"schema_version"` // "1"
	ID            string          `json:"event_id"`
	Scope         string          `json:"scope"`
	TaskID        string          `json:"task_id"`
	RunID         string          `json:"run_id"`
	Seq           int64           `json:"seq"` // strictly increasing per run; provisional events use 0
	Type          string          `json:"type"`
	Provisional   bool            `json:"provisional,omitempty"`
	CausationID   string          `json:"causation_id,omitempty"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Data          json.RawMessage `json:"data"`
	// Path, on events forwarded from descendant runs (Engine.WatchTree),
	// is the chain of call ids from the watched run down to RunID; never
	// persisted.
	Path []string `json:"path,omitempty"`
}

// Text joins the text of the text blocks (other blocks are skipped).
func Text(blocks []Block) string {
	var b strings.Builder
	for _, bl := range blocks {
		if bl.Type == BlockText {
			b.WriteString(bl.Text)
		}
	}
	return b.String()
}

// IsMedia reports a block carrying binary media (image, document, audio,
// video).
func (b Block) IsMedia() bool {
	switch b.Type {
	case BlockImage, BlockDocument, BlockAudio, BlockVideo:
		return true
	}
	return false
}

// Omitted is the text that stands in for a media block a model cannot
// take.
func (b Block) Omitted() string {
	name := b.Name
	if name == "" {
		name = b.MediaType
	}
	return fmt.Sprintf("[%s %s (%d bytes) omitted: the current model does not accept %s input]", b.Type, name, len(b.Data), b.Type)
}
