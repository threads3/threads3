package deep

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/schema"
)

// Re-exported agent and provider types so callers building standard deep
// agents only need to import package deep.
type (
	Event     = agent.Event
	EventKind = agent.EventKind
	ToolEvent = agent.ToolEvent
	Result    = agent.Result
	Input     = agent.Input
	Status    = agent.Status

	ProviderOptions = provider.Options
)

// Re-exported execution states.
const (
	StatusReady          = agent.StatusReady
	StatusPaused         = agent.StatusPaused
	StatusOutcomeUnknown = agent.StatusOutcomeUnknown
)

// Re-exported stream event kinds.
const (
	EventText          = agent.EventTextDelta
	EventThinking      = agent.EventThinkingDelta
	EventToolCallDelta = agent.EventToolCallDelta
	EventToolStart     = agent.EventToolStart
	EventToolResult    = agent.EventToolResult
	EventMessage       = agent.EventMessage
	EventCustom        = agent.EventCustom
	EventSubagentStart = EventKind("subagent_start")
	EventSubagentEnd   = EventKind("subagent_end")
)

// Re-exported sentinel errors.
var ErrNoOutput = agent.ErrNoOutput

// Prompt is new user input.
func Prompt(text string) Input { return agent.Prompt(text) }

// UserMessages is new input of whole messages (images, documents).
func UserMessages(msgs ...schema.Message) Input {
	msgs = append([]schema.Message(nil), msgs...)
	for i := range msgs {
		if msgs[i].ID == "" {
			msgs[i].ID = id.New("msg")
		}
		if msgs[i].CreatedAt.IsZero() {
			msgs[i].CreatedAt = time.Now().UTC()
		}
	}
	return Input{Messages: msgs}
}

// UserText builds a plain-text user message for UserMessages.
func UserText(text string) schema.Message {
	return schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

// Requests decodes the approval prompts of a paused result by await key.
func Requests(r *agent.Result) map[string]ApprovalRequest {
	out := map[string]ApprovalRequest{}
	if r == nil {
		return out
	}
	for _, p := range r.Pending {
		var req ApprovalRequest
		if json.Unmarshal(p.Prompt, &req) == nil && req.Tool != "" {
			out[p.Key] = req
		}
	}
	return out
}

// Decide builds resume answers for every request of res.
func Decide(res *agent.Result, decide func(ApprovalRequest) Decision) map[string]any {
	out := map[string]any{}
	for key, req := range Requests(res) {
		if len(req.Nested) == 0 {
			out[key] = decide(req)
			continue
		}
		nested := make(map[string]Decision, len(req.Nested))
		for id, nreq := range req.Nested {
			nested[id] = decide(nreq)
		}
		out[key] = nested
	}
	return out
}

// ApproveAll approves every ordinary approval request of res.
func ApproveAll(res *agent.Result) map[string]any {
	return Decide(res, func(ApprovalRequest) Decision { return Decision{Type: Approve} })
}

// RejectAll rejects every ordinary approval request of res.
func RejectAll(res *agent.Result) map[string]any {
	return Decide(res, func(ApprovalRequest) Decision { return Decision{Type: Reject} })
}

// MaxMediaBytes bounds files loaded by ImageFile, PDFFile, AudioFile and
// VideoFile (20 MiB).
const MaxMediaBytes = 20 << 20

// Part is one content attachment for PromptWith. Errors from file-loading
// helpers are deferred until PromptWith assembles the message.
type Part struct {
	block schema.Block
	err   error
}

// TextPart adds an extra text block to a multimodal prompt.
func TextPart(text string) Part {
	return Part{block: schema.Block{Type: schema.BlockText, Text: text}}
}

// ImageBytes attaches an inline image; mediaType is sniffed when empty.
func ImageBytes(mediaType string, data []byte) Part {
	if len(data) == 0 {
		return Part{err: errors.New("deep: empty image data")}
	}
	if mediaType == "" {
		mediaType = http.DetectContentType(data)
	}
	return Part{block: schema.Block{Type: schema.BlockImage, MediaType: mediaType, Data: bytes.Clone(data)}}
}

// ImageURL attaches a remote image by URL.
func ImageURL(url string) Part {
	if strings.TrimSpace(url) == "" {
		return Part{err: errors.New("deep: empty image URL")}
	}
	return Part{block: schema.Block{Type: schema.BlockImage, URL: url}}
}

// ImageFile reads an image file (PNG, JPEG, GIF or WebP, ≤ MaxMediaBytes).
func ImageFile(path string) Part {
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	mt := http.DetectContentType(data)
	switch mt {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		return Part{err: fmt.Errorf("deep: %s is not a supported image (detected %s)", path, mt)}
	}
	return Part{block: schema.Block{Type: schema.BlockImage, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

// PDFBytes attaches an inline PDF document.
func PDFBytes(name string, data []byte) Part {
	if len(data) == 0 {
		return Part{err: errors.New("deep: empty PDF data")}
	}
	if name == "" {
		name = "document.pdf"
	}
	return Part{block: schema.Block{Type: schema.BlockDocument, MediaType: "application/pdf", Data: bytes.Clone(data), Name: name}}
}

// PDFFile reads a PDF file (≤ MaxMediaBytes).
func PDFFile(path string) Part {
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return Part{err: fmt.Errorf("deep: %s is not a PDF file", path)}
	}
	return Part{block: schema.Block{Type: schema.BlockDocument, MediaType: "application/pdf", Data: data, Name: filepath.Base(path)}}
}

var audioExtMIME = map[string]string{
	".wav": "audio/wav", ".mp3": "audio/mpeg", ".ogg": "audio/ogg", ".flac": "audio/flac", ".m4a": "audio/mp4",
}

// AudioFile reads an audio file (wav/mp3/ogg/flac/m4a, ≤ MaxMediaBytes).
func AudioFile(path string) Part {
	mt := audioExtMIME[strings.ToLower(filepath.Ext(path))]
	if mt == "" {
		return Part{err: fmt.Errorf("deep: unsupported audio extension for %s", path)}
	}
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	return Part{block: schema.Block{Type: schema.BlockAudio, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

var videoExtMIME = map[string]string{".mp4": "video/mp4", ".webm": "video/webm"}

// VideoFile reads a video file (mp4/webm, ≤ MaxMediaBytes).
func VideoFile(path string) Part {
	mt := videoExtMIME[strings.ToLower(filepath.Ext(path))]
	if mt == "" {
		return Part{err: fmt.Errorf("deep: unsupported video extension for %s", path)}
	}
	data, err := readMediaFile(path)
	if err != nil {
		return Part{err: err}
	}
	return Part{block: schema.Block{Type: schema.BlockVideo, MediaType: mt, Data: data, Name: filepath.Base(path)}}
}

func readMediaFile(path string) ([]byte, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("deep: stat %s: %w", path, err)
	}
	if fi.Size() > MaxMediaBytes {
		return nil, fmt.Errorf("deep: %s exceeds %d bytes", path, MaxMediaBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("deep: read %s: %w", path, err)
	}
	return data, nil
}

// PromptWith builds a multimodal user input combining optional text and
// media attachments.
func PromptWith(text string, parts ...Part) (Input, error) {
	blocks := make([]schema.Block, 0, len(parts)+1)
	if text != "" {
		blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: text})
	}
	for _, p := range parts {
		if p.err != nil {
			return Input{}, p.err
		}
		blocks = append(blocks, p.block)
	}
	if len(blocks) == 0 {
		return Input{}, errors.New("deep: empty prompt")
	}
	return UserMessages(schema.Message{Role: schema.RoleUser, Content: blocks}), nil
}

// ChatWith sends a multimodal prompt on thread ("" = a new thread).
func (a *Agent) ChatWith(ctx context.Context, thread, text string, parts ...Part) (*agent.Result, error) {
	in, err := PromptWith(text, parts...)
	if err != nil {
		return nil, err
	}
	return a.Invoke(ctx, thread, in)
}

// Output decodes the structured answer of type T.
func Output[T any](r *agent.Result) (T, error) { return agent.Output[T](r) }

// WithDebug attaches a compact human-readable trace writer to w.
func WithDebug(w io.Writer) Option { return WithMiddleware(newDebugMW(w)) }

// AgentOption tunes the underlying agent.Config before construction.
type AgentOption func(*agent.Config)

// ChainInfo describes the middleware chain.
type ChainInfo struct {
	Entries []ChainEntry
}

type ChainEntry struct{ Name string }

// Chain returns the middleware names in execution order.
func (a *Agent) Chain() ChainInfo {
	// Middleware configuration is immutable after construction; the embedded
	// agent does not expose it, so deep records the stack while assembling.
	return ChainInfo{Entries: append([]ChainEntry(nil), a.chain...)}
}

// Chat sends one text prompt on thread ("" = a new thread).
func (a *Agent) Chat(ctx context.Context, thread, prompt string) (*agent.Result, error) {
	return a.Invoke(ctx, thread, Prompt(prompt))
}

// StreamChat streams one text prompt on thread.
func (a *Agent) StreamChat(ctx context.Context, thread, prompt string) iter.Seq2[agent.Event, error] {
	return a.Stream(ctx, thread, Prompt(prompt))
}

// Approve approves every pending approval of res.
func (a *Agent) Approve(ctx context.Context, thread string, res *agent.Result) (*agent.Result, error) {
	return a.Resume(ctx, thread, ApproveAll(res))
}

// Reject rejects every pending approval of res.
func (a *Agent) Reject(ctx context.Context, thread string, res *agent.Result, reason string) (*agent.Result, error) {
	return a.Resume(ctx, thread, Decide(res, func(ApprovalRequest) Decision {
		return Decision{Type: Reject, Message: reason}
	}))
}

// Thread is a convenience handle bound to one thread id.
type Thread struct {
	agent *Agent
	id    string
}

// Thread returns a handle for threadID ("" = create on first use).
func (a *Agent) Thread(threadID string) *Thread { return &Thread{agent: a, id: threadID} }

// NewThread returns a handle that creates its thread on first use.
func (a *Agent) NewThread() *Thread { return a.Thread("") }

// ID returns the thread id ("" until the first invocation).
func (t *Thread) ID() string { return t.id }

func (t *Thread) remember(res *agent.Result) {
	if res != nil && t.id == "" {
		t.id = res.Thread
	}
}

// Invoke sends input on the thread.
func (t *Thread) Invoke(ctx context.Context, in agent.Input) (*agent.Result, error) {
	res, err := t.agent.Invoke(ctx, t.id, in)
	t.remember(res)
	return res, err
}

// Chat sends one text prompt.
func (t *Thread) Chat(ctx context.Context, prompt string) (*agent.Result, error) {
	return t.Invoke(ctx, Prompt(prompt))
}

// Stream streams input on the thread.
func (t *Thread) Stream(ctx context.Context, in agent.Input) iter.Seq2[agent.Event, error] {
	return func(yield func(agent.Event, error) bool) {
		for ev, err := range t.agent.Stream(ctx, t.id, in) {
			if ev.Kind == agent.EventResult {
				t.remember(ev.Result)
			}
			if !yield(ev, err) {
				return
			}
		}
	}
}

// StreamChat streams one text prompt.
func (t *Thread) StreamChat(ctx context.Context, prompt string) iter.Seq2[agent.Event, error] {
	return t.Stream(ctx, Prompt(prompt))
}

// StreamChatCollect streams one text prompt, calls onEvent for each event,
// and returns the final result.
func (t *Thread) StreamChatCollect(ctx context.Context, prompt string, onEvent func(agent.Event)) (*agent.Result, error) {
	var out *agent.Result
	for ev, err := range t.StreamChat(ctx, prompt) {
		if err != nil {
			return out, err
		}
		if onEvent != nil {
			onEvent(ev)
		}
		if ev.Kind == agent.EventResult {
			out = ev.Result
		}
	}
	t.remember(out)
	return out, nil
}

// Approve approves every pending approval on the thread.
func (t *Thread) Approve(ctx context.Context, res *agent.Result) (*agent.Result, error) {
	out, err := t.agent.Resume(ctx, t.id, ApproveAll(res))
	t.remember(out)
	return out, err
}
