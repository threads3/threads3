// Package middleware holds the configuration types of the governed
// built-in middleware (govern.Config fields: tool_limit, reply_check, ...).
// The middleware themselves are agentkit middleware (agentkit/prebuilt),
// built by govern.Config.BuildAgentkit.
package middleware

import (
	"context"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
)

// CompactTool is modeled on Deep Agents' SummarizationToolMiddleware: a
// self-contained capability middleware that bundles (1) the
// `compact_conversation` tool, (2) system-prompt guidance, and (3) a
// before_model hook that folds all turns prior to the last compaction call
// into its summary.
type CompactTool struct {
	KeepRecent int `json:"keep_recent,omitempty"` // recent messages after the compaction point to keep; default 2
}

// TruncateArgs is a lightweight pre-summarization optimization: when the
// request exceeds Trigger tokens (or TriggerFraction of the active model's
// context window), large string arguments on tool_use blocks in messages
// older than the last Keep messages are clipped to MaxChars runes.
type TruncateArgs struct {
	Trigger         int     `json:"trigger,omitempty"`          // tokens; default 30000
	TriggerFraction float64 `json:"trigger_fraction,omitempty"` // 0..1 of model MaxContext
	Keep            int     `json:"keep,omitempty"`             // recent messages untouched; default 6
	MaxChars        int     `json:"max_chars,omitempty"`        // max runes per string arg; default 1500
}

// ToolLimit caps how often tools may run. Keys are tool names or globs
// ("api__crm__*"); "*" is the default. A call over a limit is not
// executed: the model gets an error result asking it to finish.
type ToolLimit struct {
	PerRun  map[string]int `json:"per_run,omitempty"`
	PerTask map[string]int `json:"per_task,omitempty"`
}

// ToolRetry retries a failed tool execution. Only tools whose effect is
// read-only are retried unless Tools names others explicitly (a retried
// write could apply twice).
type ToolRetry struct {
	MaxRetries int           `json:"max_retries,omitempty"` // default 2
	Backoff    time.Duration `json:"-"`                     // default 1s, doubled per retry
	BackoffMS  int           `json:"backoff_ms,omitempty"`
	Tools      []string      `json:"tools,omitempty"` // globs; empty = every read-only tool
	// OnAnyError also retries error results that do not look transient.
	OnAnyError bool `json:"on_any_error,omitempty"`
}

// ClearToolResults edits the request once its estimated size passes
// Trigger tokens: tool results older than the last Keep are replaced by a
// placeholder. Deterministic in the history, so replays edit alike.
type ClearToolResults struct {
	Trigger         int      `json:"trigger,omitempty"`          // estimated tokens; default 60000
	TriggerFraction float64  `json:"trigger_fraction,omitempty"` // 0..1 of model MaxContext
	Keep            int      `json:"keep,omitempty"`             // newest tool results kept intact; default 3
	PreviewLines    int      `json:"preview_lines,omitempty"`    // head+tail lines kept with line numbers; 0 = placeholder only
	Exclude         []string `json:"exclude,omitempty"`          // tool names/globs never cleared
}

// ToolSelector asks Model which tools matter for the latest user message
// when the request carries more than Threshold tools, and sends only
// those (plus Always). The pick is cached per run and user message, so a
// turn's follow-up calls see the same tools; any failure keeps every tool.
type ToolSelector struct {
	Model     model.Model
	Threshold int      // default 15
	Max       int      // tools kept; default 8
	Always    []string // never removed (globs)
}

// ModelLimit caps model calls per conversation (task): once PerTask calls
// were made, the next turn ends the run with Message instead of calling
// the model. The count lives in the durable middleware state, so it
// survives restarts and spans the conversation's runs.
type ModelLimit struct {
	PerTask int    `json:"per_task"`
	Message string `json:"message,omitempty"`
}

// KeywordReply answers matching requests without a model call: when the
// run's user message matches a rule's pattern, the run ends with Reply
// (FAQ fast paths, fixed refusals).
type KeywordReply struct {
	Rules []ReplyRule `json:"rules"`
}

// ReplyRule is one pattern → reply pair (Go RE2 pattern).
type ReplyRule struct {
	Pattern string `json:"pattern"`
	Reply   string `json:"reply"`
}

// ReplyRedact rewrites the model's text before it is stored and shown:
// every match of a rule's pattern becomes its Replace (default "***").
type ReplyRedact struct {
	Rules []RedactRule `json:"rules"`
}

// RedactRule is one pattern → replacement pair (Go RE2 pattern).
type RedactRule struct {
	Pattern string `json:"pattern"`
	Replace string `json:"replace,omitempty"`
}

// RunNotify reports every finished run to URL through Send (the host
// supplies signing and SSRF-guarded delivery). Failures are recorded on
// the run, never retried into it.
type RunNotify struct {
	URL  string
	Send func(ctx context.Context, url string, r runtime.AgentResult) error
}

// ReplyCheck validates the final reply (one without tool calls): a rule
// whose Must is "match" requires the pattern, "not_match" forbids it. A
// failing reply is sent back to the model with Feedback (at most twice).
type ReplyCheck struct {
	Rules []CheckRule `json:"rules"`
}

// CheckRule is one requirement on the reply text.
type CheckRule struct {
	Pattern  string `json:"pattern"`
	Must     string `json:"must"` // match | not_match
	Feedback string `json:"feedback,omitempty"`
}

// PII masks personal data: in what the model sees (user text and tool
// results, request-only — the stored history keeps the originals for the
// owner) and in the model's reply (persisted masked). Compare LangChain's
// PIIMiddleware.
type PII struct {
	// Types are built-in detectors: email, phone (mainland mobile),
	// id_card (mainland resident ID), bank_card, ip. Empty = all.
	Types []string `json:"types,omitempty"`
	// Custom adds named RE2 patterns.
	Custom []PIIPattern `json:"custom,omitempty"`
	// Strategy: mask (default, "[EMAIL]"…), hash ("[EMAIL:1a2b3c4d]",
	// the same value always maps to the same token) or block (a new user
	// message with personal data ends the run with BlockMessage, a reply
	// with it is replaced by BlockMessage; tool results and older
	// messages are masked).
	Strategy string `json:"strategy,omitempty"`
	// BlockMessage is the answer of block (default 检测到个人信息…).
	BlockMessage string `json:"block_message,omitempty"`
	// Input / ToolResults / Reply choose where to apply (all false = all).
	Input       bool `json:"input,omitempty"`
	ToolResults bool `json:"tool_results,omitempty"`
	Reply       bool `json:"reply,omitempty"`
}

// PIIPattern is a custom detector.
type PIIPattern struct {
	Name    string `json:"name"`
	Pattern string `json:"pattern"`
}

// Rubric evaluates the assistant's final reply against Criteria using a
// grader model (or the active model when Grader is nil) and sends failing
// replies back for revision with the grader's per-criterion gaps.
type Rubric struct {
	Criteria      []string
	Grader        model.Model
	MaxIterations int
}

// ToolSearch defers tools when there are many (compare provider tool
// search): the model sees tool_search, the Always tools and the ones it
// loaded earlier in the task; tool_search finds deferred tools by
// keyword and loads them for the next model call. Complements
// ToolSelector (which pre-filters every turn without the model asking).
type ToolSearch struct {
	// Threshold: defer only when more tools than this are offered (default 20).
	Threshold int `json:"threshold,omitempty"`
	// Always stays offered.
	Always []string `json:"always,omitempty"`
	// Max tools one search loads (default 5).
	Max int `json:"max,omitempty"`
}

// UnsupportedContent is modeled on Deep Agents' UnsupportedContentMiddleware:
// when the active model cannot accept image blocks (e.g. the user switched
// a multimodal conversation to a text-only model), it replaces image blocks
// in the outgoing request with a text notice while keeping the stored
// conversation history intact.
type UnsupportedContent struct {
	Enabled bool `json:"enabled,omitempty"`
}

// Requires lists the engine permissions each built-in exercises (configs
// are checked against a grant before they are built).
func (KeywordReply) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermFinish}
}
func (ModelLimit) Requires() []agentkit.Permission { return []agentkit.Permission{agentkit.PermFinish} }
func (ReplyCheck) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermRejectReply}
}
func (*Rubric) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermRejectReply}
}
func (ReplyRedact) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermEditReply}
}
func (CompactTool) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermHistoryEdit}
}
func (RunNotify) Requires() []agentkit.Permission { return []agentkit.Permission{agentkit.PermNetwork} }
func (PII) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermEditReply, agentkit.PermFinish}
}

// PIITypes are the built-in detector names.
var PIITypes = []string{"email", "id_card", "bank_card", "phone", "ip"}
