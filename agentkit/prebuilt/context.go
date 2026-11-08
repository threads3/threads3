package prebuilt

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// trigger resolves a token threshold: fraction of the model's context
// window when set and known, else tokens, else def.
func trigger(m model.Model, tokens int, fraction float64, def int) int {
	if fraction > 0 && m != nil && m.Capabilities().MaxContext > 0 {
		return int(float64(m.Capabilities().MaxContext) * fraction)
	}
	if tokens > 0 {
		return tokens
	}
	return def
}

// cloneMessages copies the slice and the content of every message so a
// request can be edited without touching the stored thread.
func cloneMessages(msgs []schema.Message) []schema.Message {
	out := make([]schema.Message, len(msgs))
	for i, m := range msgs {
		m.Content = append([]schema.Block(nil), m.Content...)
		out[i] = m
	}
	return out
}

// ——— ContextEditing ———

// ContextEditingConfig tunes ContextEditing.
type ContextEditingConfig struct {
	// Trigger (tokens, default 60000) or TriggerFraction of the model's
	// context window starts clearing.
	Trigger         int
	TriggerFraction float64
	// Keep newest tool results intact (default 3).
	Keep int
	// PreviewLines keeps head and tail lines of a cleared result (0 = a
	// placeholder only).
	PreviewLines int
	// Exclude tool globs are never cleared.
	Exclude []string
}

const clearedNote = "[earlier tool output cleared to save context — call the tool again if you still need it]"

// ContextEditing replaces older tool results with a placeholder in the
// request once it grows past the trigger (LangChain's ContextEditing with
// ClearToolUsesEdit). The stored thread keeps the full results.
func ContextEditing(cfg ContextEditingConfig) agentkit.Middleware {
	if cfg.Keep <= 0 {
		cfg.Keep = 3
	}
	return agentkit.WrapModelCall("clear_tool_results", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		before := estimateTokens(r.System, r.Messages)
		if before <= trigger(r.Model, cfg.Trigger, cfg.TriggerFraction, 60000) {
			return next(ctx, r)
		}
		names := map[string]string{}
		type pos struct{ m, b int }
		var results []pos
		for mi, m := range r.Messages {
			for bi, b := range m.Content {
				switch b.Type {
				case schema.BlockToolUse:
					names[b.ToolCallID] = b.ToolName
				case schema.BlockToolResult:
					results = append(results, pos{mi, bi})
				}
			}
		}
		if len(results) <= cfg.Keep {
			return next(ctx, r)
		}
		msgs := cloneMessages(r.Messages)
		cleared := 0
		for _, p := range results[:len(results)-cfg.Keep] {
			b := msgs[p.m].Content[p.b]
			if matchGlob(cfg.Exclude, names[b.ToolCallID]) || (len(b.Content) == 1 && strings.HasPrefix(b.Content[0].Text, "[earlier tool output")) {
				continue
			}
			repl := clearedNote
			if cfg.PreviewLines > 0 {
				repl = headTailPreview(textOf(b.Content), cfg.PreviewLines)
			}
			b.Content = []schema.Block{{Type: schema.BlockText, Text: repl}}
			msgs[p.m].Content[p.b] = b
			cleared++
		}
		if cleared == 0 {
			return next(ctx, r)
		}
		cp := *r
		cp.Messages = msgs
		agentkit.EmitNote(ctx, agentkit.Note{Middleware: "clear_tool_results", Hook: "wrap_model_call",
			Note: fmt.Sprintf("cleared %d older tool result(s): ~%d → ~%d tokens", cleared, before, estimateTokens(cp.System, msgs))})
		return next(ctx, &cp)
	})
}

// headTailPreview keeps n numbered lines from each end of text.
func headTailPreview(text string, n int) string {
	lines := strings.Split(text, "\n")
	if len(lines) <= n*2 {
		return clearedNote
	}
	clip := func(s string) string {
		if r := []rune(s); len(r) > 300 {
			return string(r[:300]) + "..."
		}
		return s
	}
	var b strings.Builder
	b.WriteString("[earlier tool output condensed to head/tail preview — call the tool again if you need the middle lines]\n")
	for i := range n {
		fmt.Fprintf(&b, "%4d\t%s\n", i+1, clip(lines[i]))
	}
	fmt.Fprintf(&b, "... [%d lines omitted] ...\n", len(lines)-n*2)
	for i := len(lines) - n; i < len(lines); i++ {
		fmt.Fprintf(&b, "%4d\t%s\n", i+1, clip(lines[i]))
	}
	return strings.TrimRight(b.String(), "\n")
}

// ——— TruncateArgs ———

// TruncateArgsConfig tunes TruncateArgs.
type TruncateArgsConfig struct {
	Trigger         int     // tokens, default 30000
	TriggerFraction float64 // of the model's context window
	Keep            int     // recent messages untouched, default 6
	MaxChars        int     // per string argument, default 1500
}

const argTruncSuffix = "...(truncated to save context)"

// TruncateArgs clips large string arguments of older tool calls in the
// request (Deep Agents' argument truncation: write_file / edit_file
// contents already live in the files).
func TruncateArgs(cfg TruncateArgsConfig) agentkit.Middleware {
	if cfg.Keep <= 0 {
		cfg.Keep = 6
	}
	if cfg.MaxChars <= 0 {
		cfg.MaxChars = 1500
	}
	return agentkit.WrapModelCall("truncate_args", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if len(r.Messages) <= cfg.Keep || estimateTokens(r.System, r.Messages) <= trigger(r.Model, cfg.Trigger, cfg.TriggerFraction, 30000) {
			return next(ctx, r)
		}
		msgs := cloneMessages(r.Messages)
		clipped := 0
		for mi := range len(msgs) - cfg.Keep {
			if msgs[mi].Role != schema.RoleAssistant {
				continue
			}
			for bi, bl := range msgs[mi].Content {
				if bl.Type != schema.BlockToolUse || len(bl.Input) <= cfg.MaxChars {
					continue
				}
				var obj map[string]any
				if json.Unmarshal(bl.Input, &obj) != nil {
					continue
				}
				changed := false
				for k, v := range obj {
					if s, ok := v.(string); ok && !strings.HasSuffix(s, argTruncSuffix) {
						if rs := []rune(s); len(rs) > cfg.MaxChars {
							obj[k] = string(rs[:cfg.MaxChars]) + argTruncSuffix
							changed = true
							clipped++
						}
					}
				}
				if raw, err := json.Marshal(obj); changed && err == nil {
					msgs[mi].Content[bi].Input = raw
				}
			}
		}
		if clipped == 0 {
			return next(ctx, r)
		}
		cp := *r
		cp.Messages = msgs
		agentkit.EmitNote(ctx, agentkit.Note{Middleware: "truncate_args", Hook: "wrap_model_call", Note: fmt.Sprintf("truncated %d large tool argument(s)", clipped)})
		return next(ctx, &cp)
	})
}

// ——— UnsupportedContent ———

const omittedImageNote = "[image omitted: the current model does not accept images]"

const omittedDocNote = "[document omitted: the current model does not accept documents; read it as text instead]"

// UnsupportedContent replaces image (and document) blocks in the request
// with a note when the model does not accept them (Deep Agents'
// UnsupportedContent). The stored history keeps the originals.
func UnsupportedContent() agentkit.Middleware {
	return agentkit.WrapModelCall("unsupported_content", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if r.Model == nil {
			return next(ctx, r)
		}
		caps := r.Model.Capabilities()
		if caps.Images && caps.Documents {
			return next(ctx, r)
		}
		swap := func(b schema.Block) (schema.Block, bool) {
			switch {
			case b.Type == schema.BlockImage && !caps.Images:
				return schema.Block{Type: schema.BlockText, Text: omittedImageNote}, true
			case b.Type == schema.BlockDocument && !caps.Documents:
				return schema.Block{Type: schema.BlockText, Text: omittedDocNote}, true
			}
			return b, false
		}
		msgs := cloneMessages(r.Messages)
		replaced := 0
		for i := range msgs {
			for j, b := range msgs[i].Content {
				if nb, ok := swap(b); ok {
					msgs[i].Content[j] = nb
					replaced++
					continue
				}
				if b.Type == schema.BlockToolResult {
					sub := append([]schema.Block(nil), b.Content...)
					hit := false
					for k, s := range sub {
						if nb, ok := swap(s); ok {
							sub[k] = nb
							replaced++
							hit = true
						}
					}
					if hit {
						b.Content = sub
						msgs[i].Content[j] = b
					}
				}
			}
		}
		if replaced == 0 {
			return next(ctx, r)
		}
		cp := *r
		cp.Messages = msgs
		return next(ctx, &cp)
	})
}

// ——— PromptCaching ———

// PromptCaching sets the provider prompt-cache mode of every call
// (LangChain's prompt caching middleware): "5m" or "1h" cache breakpoints,
// or "off". Providers without prompt caching ignore it (no-op).
func PromptCaching(ttl string) agentkit.Middleware {
	raw, _ := json.Marshal(ttl)
	return agentkit.WrapModelCall("prompt_caching", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		opts := make(map[string]json.RawMessage, len(r.Settings.Options)+1)
		for k, v := range r.Settings.Options {
			opts[k] = v
		}
		opts["anthropic.cache"] = raw
		cp.Settings.Options = opts
		return next(ctx, &cp)
	})
}

// ——— Summarization ———

// SummarizationConfig tunes Summarization.
type SummarizationConfig struct {
	// Model writes the summaries (nil = the agent's model).
	Model model.Model
	// Trigger (tokens) or TriggerFraction (default 0.85) of the model's
	// context window starts a summary; without a known window, 170000.
	Trigger         int
	TriggerFraction float64
	// KeepFraction of the trigger stays verbatim as recent context
	// (default 0.1), at least KeepMessages (default 6).
	KeepFraction float64
	KeepMessages int
	// Prompt is the summarizer's system prompt.
	Prompt string
}

// summary is the stored fold: Summary replaces the messages up to and
// including Through (a message ID) in requests.
type summary struct {
	Through string `json:"through"`
	Summary string `json:"summary"`
}

var summaryChannel = kernel.NewChannel[summary]("summarization")

const defaultSummaryPrompt = "Summarize the conversation so far for yourself, to continue the task without it: the user's intent and constraints, decisions made, facts and results learned, files and artifacts created or changed, open questions and the next steps. Be complete but concise."

type summarization struct {
	cfg SummarizationConfig
}

// Summarization folds old messages into a summary once the request grows
// past the trigger (LangChain's SummarizationMiddleware as Deep Agents
// uses it): the summary replaces the old messages in requests only — the
// stored thread keeps every message — and is kept in the
// "summarization" channel so later calls reuse it. A context-overflow
// error from the model forces a summary and one retry.
func Summarization(cfg SummarizationConfig) agentkit.Middleware {
	if cfg.KeepFraction <= 0 {
		cfg.KeepFraction = 0.1
	}
	if cfg.KeepMessages <= 0 {
		cfg.KeepMessages = 6
	}
	if cfg.TriggerFraction <= 0 && cfg.Trigger <= 0 {
		cfg.TriggerFraction = 0.85
	}
	if cfg.Prompt == "" {
		cfg.Prompt = defaultSummaryPrompt
	}
	return &summarization{cfg: cfg}
}

func (s *summarization) Name() string                  { return "summarization" }
func (s *summarization) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{summaryChannel} }

// fold applies the stored summary to msgs.
func fold(msgs []schema.Message, sm summary) []schema.Message {
	if sm.Through == "" {
		return msgs
	}
	for i, m := range msgs {
		if m.ID == sm.Through {
			return append([]schema.Message{summaryMessage(sm.Summary)}, msgs[i+1:]...)
		}
	}
	return msgs
}

func summaryMessage(text string) schema.Message {
	return schema.Message{ID: "summary", Role: schema.RoleUser,
		Content: []schema.Block{{Type: schema.BlockText, Text: "[Summary of the earlier conversation]\n" + text}}}
}

func (s *summarization) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	prev, _ := summaryChannel.Lookup(r.State)
	limit := trigger(r.Model, s.cfg.Trigger, s.cfg.TriggerFraction, 170000)
	sm, folded, err := s.maybeSummarize(ctx, r, prev, limit, false)
	if err != nil {
		return nil, err
	}
	cp := *r
	cp.Messages = folded
	resp, err := next(ctx, &cp)
	if err != nil && schema.CodeOf(err) == schema.CodeContextOverflow {
		if sm, folded, err = s.maybeSummarize(ctx, r, sm, limit, true); err != nil {
			return nil, err
		}
		cp.Messages = folded
		resp, err = next(ctx, &cp)
	}
	if err != nil || resp == nil || sm == prev {
		return resp, err
	}
	out := *resp
	out.Writes = append(append([]kernel.Write(nil), resp.Writes...), summaryChannel.Set(sm))
	return &out, nil
}

// maybeSummarize returns the summary to use and the folded messages;
// a new summary is written when the folded request is over limit (or
// force), covering everything but the recent tail.
func (s *summarization) maybeSummarize(ctx context.Context, r *agentkit.ModelRequest, sm summary, limit int, force bool) (summary, []schema.Message, error) {
	folded := fold(r.Messages, sm)
	if !force && estimateTokens(r.System, folded) <= limit {
		return sm, folded, nil
	}
	keep := int(float64(limit) * s.cfg.KeepFraction)
	if force {
		keep = 0 // the model refused this size: keep only KeepMessages
	}
	cut := s.cut(r.Messages, keep)
	if cut <= 0 || r.Messages[cut-1].ID == sm.Through {
		return sm, folded, nil
	}
	old := fold(r.Messages[:cut], sm)
	m := s.cfg.Model
	if m == nil {
		m = r.Model
	}
	transcript, _ := json.Marshal(old)
	st, err := m.Stream(ctx, &model.Request{System: s.cfg.Prompt, ToolChoice: "none",
		Messages: []schema.Message{agentkit.UserText(string(transcript))}})
	if err != nil {
		return sm, folded, fmt.Errorf("summarization: %w", err)
	}
	reply, err := model.Collect(st, nil)
	if err != nil {
		return sm, folded, fmt.Errorf("summarization: %w", err)
	}
	next := summary{Through: r.Messages[cut-1].ID, Summary: textOf(reply.Content)}
	agentkit.EmitNote(ctx, agentkit.Note{Middleware: "summarization", Hook: "wrap_model_call", Note: fmt.Sprintf("summarized %d message(s)", cut)})
	return next, fold(r.Messages, next), nil
}

// cut is the number of leading messages to summarize: everything but a
// recent tail of at least keepTokens and KeepMessages, starting at a user
// input so tool calls stay with their results.
func (s *summarization) cut(msgs []schema.Message, keepTokens int) int {
	i := len(msgs)
	for i > 0 && (len(msgs)-i < s.cfg.KeepMessages || estimateTokens("", msgs[i:]) < keepTokens) {
		i--
	}
	for i > 0 && !isUserInput(msgs[i]) {
		i--
	}
	return i
}

var _ agentkit.WrapModelCallHook = (*summarization)(nil)
