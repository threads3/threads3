package deep

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// CompactionPrompt is the summarization instruction: six fixed sections,
// user instructions kept verbatim.
const CompactionPrompt = `You are compacting the conversation history of an autonomous agent run.
Summarize the conversation into EXACTLY these six sections:
1. Goal — what the user is trying to accomplish.
2. User constraints and instructions — preserved VERBATIM, do not paraphrase.
3. Completed work — what has already been done.
4. File changes — files created, modified or deleted, with key details.
5. Open tasks and unresolved items — what remains to be done.
6. Key facts and evidence — important observations with their sources (file paths, command output, docs).
Be concise and factual. Output only the summary.`

// SummaryMaxTokens bounds a summary.
const SummaryMaxTokens = 4096

// SummaryDirective ends the summarizer's input so the model summarizes
// instead of continuing the task.
const SummaryDirective = "Produce the summary now, following the system instructions exactly. Do not call tools or continue the task."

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
	// Archive keeps the messages a new summary replaces somewhere the
	// agent can read them again. Returned entries commit atomically with
	// the compaction (StateBackend file updates use them); an error keeps
	// the summary unarchived.
	Archive func(ctx context.Context, name string, msgs []schema.Message) (ref string, entries []log.Entry, err error)
}

func (c SummarizationConfig) normalized() SummarizationConfig {
	if c.KeepFraction <= 0 {
		c.KeepFraction = 0.1
	}
	if c.KeepMessages <= 0 {
		c.KeepMessages = 6
	}
	if c.TriggerFraction <= 0 && c.Trigger <= 0 {
		c.TriggerFraction = 0.85
	}
	if c.Prompt == "" {
		c.Prompt = CompactionPrompt
	}
	return c
}

type summarization struct {
	cfg   SummarizationConfig
	model model.Model
}

// Summarization compacts old messages into durable log compaction entries
// once the request grows past the trigger. The current request is folded
// immediately; the compaction itself commits atomically with the reply.
func Summarization(cfg SummarizationConfig, m model.Model) agent.Middleware {
	cfg = cfg.normalized()
	return &summarization{cfg: cfg, model: cmpModel(cfg.Model, m)}
}

func cmpModel(a, b model.Model) model.Model {
	if a != nil {
		return a
	}
	return b
}

func (*summarization) Name() string { return NameSummarization }

func estimateRequest(r *model.Request) int64 {
	n := tokens.Text(r.System) + tokens.Messages(r.Messages)
	for _, t := range r.Tools {
		n += tokens.Tool(t.Name, t.Description, t.InputSchema)
	}
	return n
}

func contextLimit(m model.Model, maxOut int, cfg SummarizationConfig) int64 {
	if cfg.Trigger > 0 {
		return int64(cfg.Trigger)
	}
	window := int64(0)
	if m != nil {
		window = int64(m.Capabilities().MaxContext)
	}
	if window <= 0 {
		window = 170000
	}
	// Reserve only the output limit of this request. Capabilities.MaxOutput
	// is the provider's theoretical maximum (sometimes nearly the whole
	// window), not the size of an ordinary reply; reserving it for every
	// request would compact even short threads or make the limit negative.
	// The window/20 margin remains the default reply headroom.
	return int64(float64(window)*cfg.TriggerFraction) - int64(maxOut) - window/20
}

// compactionCut is the number of leading messages a summary replaces:
// everything but a recent tail of keepTokens/keepMessages, starting at a
// turn boundary so every tool call stays with its result.
func compactionCut(msgs []schema.Message, keepTokens int64, keepMessages int) int {
	i := len(msgs)
	for i > 0 && (len(msgs)-i < keepMessages || tokens.Messages(msgs[i:]) < keepTokens) {
		i--
	}
	for i > 0 && i < len(msgs) && !turnBoundary(msgs[i]) {
		i--
	}
	return i
}

func turnBoundary(m schema.Message) bool {
	if m.Role == schema.RoleAssistant {
		return true
	}
	if m.Role != schema.RoleUser {
		return false
	}
	for _, b := range m.Content {
		if b.Type != schema.BlockToolResult {
			return true
		}
	}
	return false
}

func summaryRequest(prompt string, msgs []schema.Message) *model.Request {
	return &model.Request{System: prompt, ToolChoice: "none", MaxOutputTokens: SummaryMaxTokens,
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText,
			Text: "<conversation>\n" + transcript(msgs) + "</conversation>\n\n" + SummaryDirective}}}}}
}

type summaryOutcome struct {
	Text     string        `json:"text"`
	Provider string        `json:"provider,omitempty"`
	Model    string        `json:"model,omitempty"`
	Usage    *schema.Usage `json:"usage,omitempty"`
}

func (o *summaryOutcome) UnmarshalJSON(raw []byte) error {
	var legacy string
	if err := json.Unmarshal(raw, &legacy); err == nil {
		*o = summaryOutcome{Text: legacy}
		return nil
	}
	type wire summaryOutcome
	var v wire
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	*o = summaryOutcome(v)
	return nil
}

func summarize(ctx context.Context, m model.Model, req *model.Request) (summaryOutcome, error) {
	st, err := m.Stream(ctx, req)
	if err != nil {
		return summaryOutcome{}, err
	}
	msg, err := model.Collect(st, nil)
	if err != nil {
		return summaryOutcome{}, err
	}
	if msg == nil {
		return summaryOutcome{}, fmt.Errorf("the summarizer returned no message")
	}
	var usage *schema.Usage
	if msg.Usage != nil {
		cp := *msg.Usage
		usage = &cp
	}
	return summaryOutcome{Text: schema.Text(msg.Content), Provider: msg.Provider, Model: msg.Model, Usage: usage}, nil
}

func usageModelName(m model.Model) string {
	if m == nil {
		return ""
	}
	info := m.Info()
	if info.Provider == "" {
		return info.Model
	}
	if info.Model == "" {
		return info.Provider
	}
	return info.Provider + ":" + info.Model
}

func sourceForMessage(view log.View, msgs []schema.Message, index int) string {
	if index < 0 || index >= len(msgs) {
		return ""
	}
	id := msgs[index].ID
	for i, m := range view.Messages {
		if m.ID == id && i < len(view.Sources) {
			return view.Sources[i]
		}
	}
	if index < len(view.Sources) && len(view.Messages) == len(msgs) {
		return view.Sources[index]
	}
	return ""
}

func summaryText(summary string, archived []string) string {
	text := "[Summary of the earlier conversation]\n" + summary
	if len(archived) > 0 {
		text += "\n\n(The summarized messages are kept in full in " + strings.Join(archived, ", ") + "; read or grep them when you need details.)"
	}
	return text
}

func (s *summarization) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		rt := agent.RuntimeOf(ctx)
		if rt == nil || len(req.Messages) == 0 {
			return next(ctx, req)
		}
		limit := contextLimit(s.model, req.MaxOutputTokens, s.cfg)
		if limit > 0 && estimateRequest(req) <= limit {
			return next(ctx, req)
		}
		keep := int64(float64(limit) * s.cfg.KeepFraction)
		cut := compactionCut(req.Messages, keep, s.cfg.KeepMessages)
		if cut <= 0 {
			return next(ctx, req)
		}
		dc, ok := durable.FromContext(ctx)
		if !ok {
			return nil, fmt.Errorf("deep: summarization outside durable execution")
		}
		old := append([]schema.Message(nil), req.Messages[:cut]...)
		summary, err := durable.StepEntries(dc, "summarize", func(stepCtx context.Context) (summaryOutcome, []log.Entry, error) {
			if s.model == nil {
				return summaryOutcome{}, nil, fmt.Errorf("deep: summarization without a model")
			}
			outcome, err := summarize(stepCtx, s.model, summaryRequest(s.cfg.Prompt, old))
			if err != nil {
				return summaryOutcome{}, nil, err
			}
			agent.ReportUsage(stepCtx, outcome.Usage)
			modelName := outcome.Model
			if modelName == "" {
				modelName = usageModelName(s.model)
			}
			usage := schema.Usage{Known: false}
			if outcome.Usage != nil {
				usage = *outcome.Usage
			}
			providerName := outcome.Provider
			if providerName == "" {
				providerName = s.model.Info().Provider
			}
			ue, err := log.Usage.New(log.UsageData{Kind: "auxiliary", Provider: providerName, Model: modelName, Usage: usage})
			if err != nil {
				return summaryOutcome{}, nil, err
			}
			return outcome, []log.Entry{ue}, nil
		})
		if err != nil {
			return nil, fmt.Errorf("summarization: %w", err)
		}
		var archived []string
		var archiveEntries []log.Entry
		if s.cfg.Archive != nil {
			through := req.Messages[cut-1].ID
			ref, entries, aerr := s.cfg.Archive(ctx, through, old)
			if aerr == nil && ref != "" {
				archived = append(archived, ref)
				archiveEntries = append(archiveEntries, entries...)
			}
		}
		text := summaryText(summary.Text, archived)
		folded := schema.Message{ID: "summary-" + req.Messages[cut-1].ID, Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: text, Source: "summary"}}}
		cp := *req
		cp.Messages = append([]schema.Message{folded}, append([]schema.Message(nil), req.Messages[cut:]...)...)
		resp, err := next(ctx, &cp)
		if err != nil {
			return nil, err
		}
		firstKept := sourceForMessage(rt.View, req.Messages, cut)
		comp, err := log.Compaction.New(log.CompactionData{Summary: text, FirstKept: firstKept,
			System:       &log.SystemState{Sections: append([]log.Section(nil), rt.View.System.Sections...), Tools: append([]model.ToolDef(nil), rt.View.System.Tools...)},
			TokensBefore: estimateRequest(req)})
		if err != nil {
			return nil, err
		}
		resp.Entries = append(resp.Entries, archiveEntries...)
		resp.Entries = append(resp.Entries, comp)
		return resp, nil
	}
}

// TruncateArgsConfig tunes TruncateArgs.
type TruncateArgsConfig struct {
	TriggerFraction float64
	MaxChars        int
	Tools           []string
	Suffix          string
}

type truncateArgs struct{ cfg TruncateArgsConfig }

// TruncateArgs clips old large tool inputs in requests; the files hold
// their full contents, so the stored conversation need not repeat them.
func TruncateArgs(cfg TruncateArgsConfig) agent.Middleware {
	if cfg.MaxChars <= 0 {
		cfg.MaxChars = 2000
	}
	if cfg.TriggerFraction <= 0 {
		cfg.TriggerFraction = 0.5
	}
	if cfg.Suffix == "" {
		cfg.Suffix = "…(truncated)"
	}
	return truncateArgs{cfg: cfg}
}

func (truncateArgs) Name() string { return "truncate_args" }

func (t truncateArgs) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		limit := int64(170000 * t.cfg.TriggerFraction)
		if estimateRequest(req) < limit {
			return next(ctx, req)
		}
		allowed := map[string]bool{}
		for _, n := range t.cfg.Tools {
			allowed[n] = true
		}
		msgs := append([]schema.Message(nil), req.Messages...)
		changed := false
		for i := range msgs {
			msgs[i].Content = append([]schema.Block(nil), msgs[i].Content...)
			for j, b := range msgs[i].Content {
				if b.Type != schema.BlockToolUse || !allowed[b.ToolName] || len(b.Input) <= t.cfg.MaxChars {
					continue
				}
				var v map[string]json.RawMessage
				if json.Unmarshal(b.Input, &v) != nil {
					continue
				}
				edited := false
				for k, raw := range v {
					if len(raw) <= t.cfg.MaxChars {
						continue
					}
					var str string
					if json.Unmarshal(raw, &str) != nil || len(str) <= t.cfg.MaxChars {
						continue
					}
					str = str[:t.cfg.MaxChars] + t.cfg.Suffix
					enc, _ := json.Marshal(str)
					v[k] = enc
					edited = true
				}
				if edited {
					raw, _ := json.Marshal(v)
					b.Input = raw
					msgs[i].Content[j] = b
					changed = true
				}
			}
		}
		if !changed {
			return next(ctx, req)
		}
		cp := *req
		cp.Messages = msgs
		return next(ctx, &cp)
	}
}

type compactTool struct{}

// CompactTool gives the agent a compact_conversation tool to fold the
// conversation so far into its own summary at a natural break.
func CompactTool() agent.Middleware { return compactTool{} }

func (compactTool) Name() string { return "compact_tool" }

func (compactTool) Prompt(agent.PromptContext) string {
	return "When a long task reaches a natural break and the earlier conversation is no longer needed in detail, call compact_conversation with a complete summary (goals, decisions, results, files, next steps); it replaces the earlier messages in your context."
}

func (compactTool) Tools() []tool.Tool {
	type in struct {
		Summary string `json:"summary" desc:"complete summary of the conversation so far"`
	}
	return []tool.Tool{tool.Typed(tool.Spec{Name: "compact_conversation", Version: "1", Effect: tool.EffectReadOnly, Idempotent: true,
		Description: "Replace the conversation so far in your context with your summary."},
		func(ctx context.Context, c tool.Call, a in) (tool.Result, error) {
			if strings.TrimSpace(a.Summary) == "" {
				return tool.TextResult("summary required", true), nil
			}
			rt := agent.RuntimeOf(ctx)
			if rt == nil || len(rt.Entries) == 0 {
				return tool.TextResult("compact_conversation is unavailable outside an agent thread", true), nil
			}
			firstKept := rt.Entries[len(rt.Entries)-1].ID
			text := summaryText(a.Summary, nil)
			e, err := log.Compaction.New(log.CompactionData{Summary: text, FirstKept: firstKept,
				System: &log.SystemState{Sections: append([]log.Section(nil), rt.View.System.Sections...), Tools: append([]model.ToolDef(nil), rt.View.System.Tools...)}})
			if err != nil {
				return tool.Result{}, err
			}
			if err := agent.WriteEntries(ctx, e); err != nil {
				return tool.Result{}, err
			}
			return tool.TextResult("conversation compacted", false), nil
		})}
}

type promptCaching string

func (promptCaching) Name() string { return "prompt_caching" }

func (p promptCaching) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		cp := *req
		opts := make(map[string]json.RawMessage, len(req.Options)+1)
		for k, v := range req.Options {
			opts[k] = append(json.RawMessage(nil), v...)
		}
		raw, _ := json.Marshal(string(p))
		opts["anthropic.cache"] = raw
		cp.Options = opts
		return next(ctx, &cp)
	}
}

// promptCachingMW sets the provider prompt-cache mode of every call.
func promptCachingMW(ttl string) agent.Middleware { return promptCaching(ttl) }

type unsupportedContent struct{ m model.Model }

func (unsupportedContent) Name() string { return "unsupported_content" }

func (u unsupportedContent) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		if u.m == nil {
			return next(ctx, req)
		}
		caps := u.m.Capabilities()
		msgs := append([]schema.Message(nil), req.Messages...)
		changed := false
		var filter func([]schema.Block) []schema.Block
		filter = func(bs []schema.Block) []schema.Block {
			out := append([]schema.Block(nil), bs...)
			for j, b := range out {
				if len(b.Content) > 0 {
					b.Content = filter(b.Content)
				}
				supported := true
				kind := ""
				switch b.Type {
				case schema.BlockImage:
					supported, kind = caps.Images, "image"
				case schema.BlockDocument:
					supported, kind = caps.Documents, "document"
				case schema.BlockAudio:
					supported, kind = caps.Audio, "audio"
				case schema.BlockVideo:
					supported, kind = caps.Video, "video"
				}
				if kind != "" && !supported {
					b = schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("[%s omitted: the model does not accept it]", kind)}
					changed = true
				}
				out[j] = b
			}
			return out
		}
		for i := range msgs {
			msgs[i].Content = filter(msgs[i].Content)
		}
		if !changed {
			return next(ctx, req)
		}
		cp := *req
		cp.Messages = msgs
		return next(ctx, &cp)
	}
}

type modelRefusal bool

func (modelRefusal) Name() string { return "model_refusal" }

// WrapModel implements refusal handling. keep=true keeps a provider refusal
// as the thread's answer; keep=false turns it into a model error.
func (m modelRefusal) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		resp, err := next(ctx, req)
		if err != nil || resp == nil || bool(m) || resp.Message.StopReason != schema.StopRefusal {
			return resp, err
		}
		return nil, schema.Errorf(schema.CodeModelRefused, "model refused")
	}
}
