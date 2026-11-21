package deep

import (
	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/schema"
)

// Re-exported agentkit types so callers building standard deep agents
// only need to import package deep.
type (
	Event           = agentkit.Event
	EventKind       = agentkit.EventKind
	ToolEvent       = agentkit.ToolEvent
	ToolCallDelta   = agentkit.ToolCallDelta
	Result          = agentkit.Result
	Input           = agentkit.Input
	InvokeOption    = agentkit.InvokeOption
	ApprovalRequest = agentkit.ApprovalRequest
	Decision        = agentkit.Decision
	DecisionType    = agentkit.DecisionType
	InterruptConfig = agentkit.InterruptConfig
	Part            = agentkit.Part
)

// Re-exported stream event kinds and approval decision types.
const (
	EventText          = agentkit.EventText
	EventThinking      = agentkit.EventThinking
	EventToolCallDelta = agentkit.EventToolCallDelta
	EventToolStart     = agentkit.EventToolStart
	EventToolResult    = agentkit.EventToolResult
	EventMessage       = agentkit.EventMessage
	EventInterrupt     = agentkit.EventInterrupt
	EventCustom        = agentkit.EventCustom
	EventSubagentStart = agentkit.EventSubagentStart
	EventSubagentEnd   = agentkit.EventSubagentEnd

	Approve = agentkit.Approve
	Edit    = agentkit.Edit
	Reject  = agentkit.Reject
	Respond = agentkit.Respond
)

// Re-exported sentinel errors.
var (
	ErrNoOutput    = agentkit.ErrNoOutput
	ErrInterrupted = agentkit.ErrInterrupted
)

// Re-exported input, multimodal, approval and debugging helpers.
var (
	Prompt       = agentkit.Prompt
	PromptWith   = agentkit.PromptWith
	TextPart     = agentkit.TextPart
	ImageBytes   = agentkit.ImageBytes
	ImageFile    = agentkit.ImageFile
	ImageURL     = agentkit.ImageURL
	PDFBytes     = agentkit.PDFBytes
	PDFFile      = agentkit.PDFFile
	AudioFile    = agentkit.AudioFile
	VideoFile    = agentkit.VideoFile
	UserMessages = agentkit.UserMessages
	Resume       = agentkit.Resume
	ResumeEach   = agentkit.ResumeEach
	Continue     = agentkit.Continue
	ApproveAll   = agentkit.ApproveAll
	Requests     = agentkit.Requests
	Decide       = agentkit.Decide
	WithContext  = agentkit.WithContext
	NewModelLog  = agentkit.NewModelLog
)

// Output decodes the structured answer of type T produced with WithOutput[T].
func Output[T any](r *Result) (T, error) { return agentkit.Output[T](r) }

// UserText builds a plain-text user message for UserMessages.
func UserText(text string) schema.Message { return agentkit.UserText(text) }
