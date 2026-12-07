package contextplan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// OffloadStore writes large tool-result content deterministically. Ref is
// the path or URI the model should use to read the full content again.
type OffloadStore interface {
	Put(ctx context.Context, key string, data []byte) (ref string, entries []log.Entry, err error)
}

// OffloadResultsConfig tunes OffloadResults.
type OffloadResultsConfig struct {
	Store           OffloadStore
	ThresholdTokens int64
	KeepRecent      int
}

type offloadResults struct{ cfg OffloadResultsConfig }

// OffloadResults moves large old textual tool results to external storage
// and leaves a small reference plus preview in the request.
func OffloadResults(cfg OffloadResultsConfig) Transform {
	if cfg.ThresholdTokens <= 0 {
		cfg.ThresholdTokens = 2000
	}
	if cfg.KeepRecent <= 0 {
		cfg.KeepRecent = 8
	}
	return offloadResults{cfg: cfg}
}

func (offloadResults) Name() string { return "offload_results" }

func resultText(bs []schema.Block) (string, bool) {
	var b strings.Builder
	for _, block := range bs {
		if block.Type != schema.BlockText {
			return "", false
		}
		b.WriteString(block.Text)
	}
	return b.String(), true
}

func preview(text string, max int) string {
	lines := strings.SplitN(text, "\n", 9)
	if len(lines) > 8 {
		lines = lines[:8]
	}
	out := strings.Join(lines, "\n")
	if len(out) > max {
		out = out[:max]
	}
	return out
}

func (o offloadResults) Apply(ctx context.Context, p *Plan) error {
	if o.cfg.Store == nil {
		return nil
	}
	before := p.Tokens()
	changed, skipped := 0, 0
	cut := len(p.Request.Messages) - o.cfg.KeepRecent
	if cut < 0 {
		cut = 0
	}
	for mi := 0; mi < cut; mi++ {
		m := &p.Request.Messages[mi]
		for bi, block := range m.Content {
			if block.Type != schema.BlockToolResult || tokens.Blocks(block.Content) < o.cfg.ThresholdTokens {
				continue
			}
			text, ok := resultText(block.Content)
			if !ok {
				continue
			}
			sum := sha256.Sum256([]byte(block.ToolCallID + "\x00" + text))
			key := hex.EncodeToString(sum[:8])
			ref, entries, err := o.cfg.Store.Put(ctx, key, []byte(text))
			if err != nil || ref == "" {
				// Offloading is an optimization. Some backends (notably a
				// workspace scoped to a tool call) cannot write outside tool
				// execution; keep the original result rather than blocking the turn.
				skipped++
				continue
			}
			p.Entries = append(p.Entries, entries...)
			block.Content = []schema.Block{{Type: schema.BlockText, Text: fmt.Sprintf(
				"[large tool result saved to %s; use file tools to read more]\n%s", ref, preview(text, 1200))}}
			m.Content[bi] = block
			changed++
		}
	}
	if changed > 0 {
		p.Record(o.Name(), "offload", "history", fmt.Sprintf("%d tool results", changed), before)
	}
	if skipped > 0 {
		p.Record(o.Name(), "skip", "history", fmt.Sprintf("%d tool results could not be written", skipped), before)
	}
	return nil
}

// TruncateArgsConfig tunes TruncateArgs.
type TruncateArgsConfig struct {
	TriggerFraction float64
	MaxChars        int
	Tools           []string
	Suffix          string
}

type truncateArgs struct{ cfg TruncateArgsConfig }

// TruncateArgs clips large string arguments of old write/edit-like tool
// calls once the request pressure makes repetition wasteful.
func TruncateArgs(cfg TruncateArgsConfig) Transform {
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

func (t truncateArgs) Apply(ctx context.Context, p *Plan) error {
	limit := int64(float64(p.Budget.WindowTokens(p.Model)) * t.cfg.TriggerFraction)
	before := p.Tokens()
	if before < limit {
		return nil
	}
	allowed := map[string]bool{}
	for _, n := range t.cfg.Tools {
		allowed[n] = true
	}
	changed := 0
	for mi := range p.Request.Messages {
		for bi, block := range p.Request.Messages[mi].Content {
			if block.Type != schema.BlockToolUse || !allowed[block.ToolName] || len(block.Input) <= t.cfg.MaxChars {
				continue
			}
			var v map[string]json.RawMessage
			if json.Unmarshal(block.Input, &v) != nil {
				continue
			}
			edited := false
			for k, raw := range v {
				var str string
				if json.Unmarshal(raw, &str) != nil || len(str) <= t.cfg.MaxChars {
					continue
				}
				enc, _ := json.Marshal(str[:t.cfg.MaxChars] + t.cfg.Suffix)
				v[k] = enc
				edited = true
			}
			if edited {
				raw, _ := json.Marshal(v)
				block.Input = raw
				p.Request.Messages[mi].Content[bi] = block
				changed++
			}
		}
	}
	if changed > 0 {
		p.Record(t.Name(), "truncate", "history", fmt.Sprintf("%d tool inputs", changed), before)
	}
	return nil
}

// ClearToolResultsConfig tunes ClearToolResults.
type ClearToolResultsConfig struct {
	TriggerFraction float64
	KeepRecent      int
	Placeholder     string
}

type clearToolResults struct{ cfg ClearToolResultsConfig }

// ClearToolResults replaces very old tool-result payloads with a small
// placeholder after more lossless compression stages have had a chance to
// run. Tool-use/result pairing is preserved.
func ClearToolResults(cfg ClearToolResultsConfig) Transform {
	if cfg.TriggerFraction <= 0 {
		cfg.TriggerFraction = 0.75
	}
	if cfg.KeepRecent <= 0 {
		cfg.KeepRecent = 12
	}
	if cfg.Placeholder == "" {
		cfg.Placeholder = "[old tool result cleared to fit the context window]"
	}
	return clearToolResults{cfg: cfg}
}

func (clearToolResults) Name() string { return "clear_tool_results" }

func (c clearToolResults) Apply(ctx context.Context, p *Plan) error {
	before := p.Tokens()
	trigger := int64(float64(p.Budget.WindowTokens(p.Model)) * c.cfg.TriggerFraction)
	if before < trigger {
		return nil
	}
	cut := len(p.Request.Messages) - c.cfg.KeepRecent
	if cut < 0 {
		cut = 0
	}
	changed := 0
	for mi := 0; mi < cut; mi++ {
		for bi, block := range p.Request.Messages[mi].Content {
			if block.Type != schema.BlockToolResult || len(block.Content) == 0 {
				continue
			}
			block.Content = []schema.Block{{Type: schema.BlockText, Text: c.cfg.Placeholder}}
			p.Request.Messages[mi].Content[bi] = block
			changed++
		}
	}
	if changed > 0 {
		p.Record(c.Name(), "clear", "history", fmt.Sprintf("%d tool results", changed), before)
	}
	return nil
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

func transcriptResultText(bs []schema.Block) string {
	var b strings.Builder
	for _, block := range bs {
		if block.Type == schema.BlockText {
			b.WriteString(block.Text)
		} else {
			b.WriteString("[" + string(block.Type) + " content omitted]")
		}
	}
	return b.String()
}

func transcript(msgs []schema.Message) string {
	var b strings.Builder
	for _, m := range msgs {
		b.WriteString(strings.ToUpper(string(m.Role)))
		b.WriteString(":\n")
		for _, block := range m.Content {
			switch block.Type {
			case schema.BlockText:
				b.WriteString(block.Text)
			case schema.BlockThinking:
				b.WriteString("[thinking] " + block.Thinking)
			case schema.BlockToolUse:
				b.WriteString("[tool use] " + block.ToolName + " " + string(block.Input))
			case schema.BlockToolResult:
				b.WriteString("[tool result] " + transcriptResultText(block.Content))
			default:
				b.WriteString("[" + string(block.Type) + "]")
			}
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// SummarizeFunc produces a compaction summary for req. Provider and model
// identify the auxiliary model when the implementation used one; usage is
// recorded with the compaction when present.
type SummarizeFunc func(ctx context.Context, req *model.Request) (text, provider, modelName string, usage *schema.Usage, err error)

// SummarizeConfig tunes Summarize.
type SummarizeConfig struct {
	Model        model.Model
	Summarizer   SummarizeFunc
	Prompt       string
	Trigger      int
	KeepFraction float64
	KeepMessages int
	Archive      func(ctx context.Context, name string, msgs []schema.Message) (ref string, entries []log.Entry, err error)
}

type summarizeTransform struct{ cfg SummarizeConfig }

// Summarize folds old history into a durable compaction entry once the plan
// crosses the trigger budget. The original messages can be archived by the
// configured Archive callback.
func Summarize(cfg SummarizeConfig) Transform {
	if cfg.KeepFraction <= 0 {
		cfg.KeepFraction = 0.1
	}
	if cfg.KeepMessages <= 0 {
		cfg.KeepMessages = 6
	}
	if cfg.Prompt == "" {
		cfg.Prompt = `You are compacting the conversation history of an autonomous agent run.
Summarize the conversation into EXACTLY these six sections:
1. Goal — what the user is trying to accomplish.
2. User constraints and instructions — preserved VERBATIM, do not paraphrase.
3. Completed work — what has already been done.
4. File changes — files created, modified or deleted, with key details.
5. Open tasks and unresolved items — what remains to be done.
6. Key facts and evidence — important observations with their sources (file paths, command output, docs).
Be concise and factual. Output only the summary.`
	}
	return summarizeTransform{cfg: cfg}
}

func (summarizeTransform) Name() string { return "summarize" }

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

func summaryRequest(prompt string, msgs []schema.Message) *model.Request {
	return &model.Request{System: prompt, ToolChoice: "none", MaxOutputTokens: 4096,
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText,
			Text: "<conversation>\n" + transcript(msgs) + "</conversation>\n\nProduce the summary now, following the system instructions exactly. Do not call tools or continue the task."}}}}}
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

func summaryText(summary string, archived []string) string {
	text := "[Summary of the earlier conversation]\n" + summary
	if len(archived) > 0 {
		text += "\n\n(The summarized messages are kept in full in " + strings.Join(archived, ", ") + "; read or grep them when you need details.)"
	}
	return text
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

// ModelSummarizer is the default summarizer backed by m.
func ModelSummarizer(m model.Model) SummarizeFunc {
	return func(ctx context.Context, req *model.Request) (string, string, string, *schema.Usage, error) {
		stream, err := m.Stream(ctx, req)
		if err != nil {
			return "", "", "", nil, err
		}
		msg, err := model.Collect(stream, nil)
		if err != nil {
			return "", "", "", nil, err
		}
		if msg == nil {
			return "", "", "", nil, fmt.Errorf("summarizer returned no message")
		}
		var usage *schema.Usage
		if msg.Usage != nil {
			u := *msg.Usage
			usage = &u
		}
		return schema.Text(msg.Content), msg.Provider, msg.Model, usage, nil
	}
}

func (s summarizeTransform) Apply(ctx context.Context, p *Plan) error {
	before := p.Tokens()
	trigger := p.Budget.TriggerLimit(p.Model, &p.Request)
	if s.cfg.Trigger > 0 {
		trigger = int64(s.cfg.Trigger)
	} else if s.cfg.Model != nil {
		// The transcript must fit the summarizer, not merely the primary model.
		// A smaller auxiliary model therefore lowers the compaction trigger.
		if window := int64(s.cfg.Model.Capabilities().MaxContext); window > 0 {
			reserve := int64(p.Budget.ReserveOutput)
			if p.Request.MaxOutputTokens > 0 {
				reserve += int64(p.Request.MaxOutputTokens)
			}
			st := int64(float64(window)*p.Budget.TriggerFraction) - reserve - window/20
			if st < trigger {
				trigger = st
			}
		}
	}
	if trigger <= 0 || before <= trigger || len(p.Request.Messages) == 0 {
		return nil
	}
	keep := int64(float64(trigger) * s.cfg.KeepFraction)
	cut := compactionCut(p.Request.Messages, keep, s.cfg.KeepMessages)
	if cut <= 0 {
		return nil
	}
	dc, ok := durable.FromContext(ctx)
	if !ok {
		return fmt.Errorf("summarize outside durable execution")
	}
	archiveSource := p.original
	if len(archiveSource) != len(p.Request.Messages) {
		archiveSource = p.Request.Messages
	}
	archiveOld := CloneRequest(&model.Request{Messages: archiveSource[:cut]}).Messages
	// The summarizer sees the same bounded/transformed prefix that caused
	// compaction; archiveOld independently preserves the original payloads.
	old := CloneRequest(&model.Request{Messages: p.Request.Messages[:cut]}).Messages
	summary, err := durable.StepEntries(dc, "summarize", func(stepCtx context.Context) (summaryOutcome, []log.Entry, error) {
		summarizer := s.cfg.Summarizer
		if summarizer == nil {
			if s.cfg.Model == nil {
				return summaryOutcome{}, nil, fmt.Errorf("summarize without a model")
			}
			summarizer = ModelSummarizer(s.cfg.Model)
		}
		text, providerName, modelName, usageOut, err := summarizer(stepCtx, summaryRequest(s.cfg.Prompt, old))
		if err != nil {
			return summaryOutcome{}, nil, err
		}
		outcome := summaryOutcome{Text: text, Provider: providerName, Model: modelName, Usage: usageOut}
		if outcome.Usage != nil {
			agent.ReportUsage(stepCtx, outcome.Usage)
		}
		if modelName == "" {
			modelName = usageModelName(s.cfg.Model)
		}
		usage := schema.Usage{Known: false}
		if outcome.Usage != nil {
			usage = *outcome.Usage
		}
		if providerName == "" && s.cfg.Model != nil {
			providerName = s.cfg.Model.Info().Provider
		}
		ue, err := log.Usage.New(log.UsageData{Kind: "auxiliary", Provider: providerName, Model: modelName, Usage: usage})
		if err != nil {
			return summaryOutcome{}, nil, err
		}
		return outcome, []log.Entry{ue}, nil
	})
	if err != nil {
		return err
	}
	var archived []string
	var archiveEntries []log.Entry
	if s.cfg.Archive != nil {
		through := p.Request.Messages[cut-1].ID
		ref, entries, aerr := s.cfg.Archive(ctx, through, archiveOld)
		if aerr == nil && ref != "" {
			archived = append(archived, ref)
			archiveEntries = append(archiveEntries, entries...)
		}
	}
	text := summaryText(summary.Text, archived)
	summaryTaint := schema.TaintTrusted
	if schema.MessagesUntrusted(archiveOld) {
		summaryTaint = schema.TaintUntrusted
	}
	folded := schema.Message{ID: "summary-" + p.Request.Messages[cut-1].ID, Role: schema.RoleUser,
		Content: []schema.Block{{Type: schema.BlockText, Text: text, Source: "summary", Taint: summaryTaint}}}
	original := append([]schema.Message(nil), p.Request.Messages...)
	p.Request.Messages = append([]schema.Message{folded}, append([]schema.Message(nil), p.Request.Messages[cut:]...)...)
	rt := agent.RuntimeOf(ctx)
	if rt != nil {
		firstKept := sourceForMessage(rt.View, original, cut)
		comp, err := log.Compaction.New(log.CompactionData{Summary: text, FirstKept: firstKept,
			System:       &log.SystemState{Sections: append([]log.Section(nil), rt.View.System.Sections...), Tools: append([]model.ToolDef(nil), rt.View.System.Tools...)},
			TokensBefore: before, Taint: summaryTaint})
		if err != nil {
			return err
		}
		p.Entries = append(p.Entries, archiveEntries...)
		p.Entries = append(p.Entries, comp)
	} else {
		p.Entries = append(p.Entries, archiveEntries...)
	}
	p.Record(s.Name(), "compact", "history", fmt.Sprintf("%d messages folded", cut), before)
	return nil
}

type systemPart struct{ name, text string }

func splitSystem(system string) []systemPart {
	if strings.TrimSpace(system) == "" {
		return nil
	}
	parts := []systemPart{{name: "system.base"}}
	cur := 0
	for _, line := range strings.SplitAfter(system, "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "## ") && strings.TrimSpace(parts[cur].text) != "" {
			name := slug(strings.TrimSpace(strings.TrimPrefix(trim, "## ")))
			if name == "" {
				name = "section"
			}
			parts = append(parts, systemPart{name: "system." + name})
			cur++
		}
		parts[cur].text += line
	}
	return parts
}

func joinSystemParts(parts []systemPart) string {
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(p.text)
	}
	return b.String()
}

type fit struct{}

// Fit drops low-priority context when earlier transforms still leave the
// request over budget. It prunes whole leading turns first so tool calls and
// results never separate.
func Fit() Transform { return fit{} }

func (fit) Name() string { return "fit" }

func leadingTurnCut(msgs []schema.Message) int {
	// Drop only a whole user-initiated turn. Cutting at an assistant message
	// can separate that assistant's tool_use blocks from their tool_result
	// messages in the active turn, which providers reject as orphaned results.
	for i := 1; i < len(msgs); i++ {
		m := msgs[i]
		if m.Role != schema.RoleUser {
			continue
		}
		toolOnly := len(m.Content) > 0
		for _, b := range m.Content {
			if b.Type != schema.BlockToolResult {
				toolOnly = false
				break
			}
		}
		if !toolOnly {
			return i
		}
	}
	return 0
}

func (fit) Apply(ctx context.Context, p *Plan) error {
	before := p.Tokens()
	// Explicit per-section caps are user intent and apply before the global
	// window fit. History is pruned whole turns; optional system sections are
	// dropped as units; tools are dropped from the end only when their own cap
	// requires it.
	for section, capTokens := range p.Budget.SectionLimits {
		if capTokens <= 0 {
			continue
		}
		limit := int64(capTokens)
		switch {
		case section == "history":
			dropped := 0
			for tokens.Messages(p.Request.Messages) > limit && len(p.Request.Messages) > 1 {
				cut := leadingTurnCut(p.Request.Messages)
				if cut <= 0 {
					break
				}
				p.Request.Messages = append([]schema.Message(nil), p.Request.Messages[cut:]...)
				dropped += cut
			}
			if dropped > 0 {
				p.Record("fit", "section_cap", section, fmt.Sprintf("%d oldest messages", dropped), before)
			}
		case section == "tools":
			dropped := 0
			for len(p.Request.Tools) > 0 {
				var n int64
				for _, t := range p.Request.Tools {
					n += tokens.Tool(t.Name, t.Description, t.InputSchema)
				}
				if n <= limit {
					break
				}
				p.Request.Tools = p.Request.Tools[:len(p.Request.Tools)-1]
				dropped++
			}
			if dropped > 0 {
				p.Record("fit", "section_cap", section, fmt.Sprintf("%d trailing tools", dropped), before)
			}
		case strings.HasPrefix(section, "system."):
			parts := splitSystem(p.Request.System)
			removed := false
			kept := parts[:0]
			for _, part := range parts {
				if part.name == section && section != "system.base" && tokens.Text(part.text) > limit {
					removed = true
					continue
				}
				kept = append(kept, part)
			}
			if removed {
				p.Request.System = joinSystemParts(kept)
				p.Record("fit", "section_cap", section, "section dropped", before)
			}
		}
	}
	limit := p.Budget.InputLimit(p.Model, &p.Request)
	if p.Tokens() <= limit {
		return nil
	}
	dropped := 0
	for p.Tokens() > limit && len(p.Request.Messages) > 1 {
		cut := leadingTurnCut(p.Request.Messages)
		if cut <= 0 {
			break
		}
		p.Request.Messages = append([]schema.Message(nil), p.Request.Messages[cut:]...)
		dropped += cut
	}
	if dropped > 0 {
		p.Record("fit", "drop_turns", "history", fmt.Sprintf("%d oldest messages", dropped), before)
	}
	// System prompt sections are instructions, not disposable context.
	// Once history reaches its minimum, only tool definitions are dropped;
	// an irreducible system prompt is sent over budget rather than silently
	// losing required rules.
	for p.Tokens() > limit && len(p.Request.Tools) > 0 {
		name := p.Request.Tools[len(p.Request.Tools)-1].Name
		p.Request.Tools = p.Request.Tools[:len(p.Request.Tools)-1]
		p.Record("fit", "drop_tool", "tools", name, before)
	}
	return nil
}

// CacheLayoutConfig tunes CacheLayout.
type CacheLayoutConfig struct {
	TTL string
}

type cacheLayout struct{ cfg CacheLayoutConfig }

// CacheLayout keeps stable sections ahead of volatile history and marks the
// request for provider-native prompt caching. Anthropic adapters translate
// the marker into their limited cache breakpoints; OpenAI-compatible
// providers rely on the stable prefix.
func CacheLayout(cfg CacheLayoutConfig) Transform {
	if cfg.TTL == "" {
		cfg.TTL = "5m"
	}
	return cacheLayout{cfg: cfg}
}

func (cacheLayout) Name() string { return "cache_layout" }

func (c cacheLayout) Apply(ctx context.Context, p *Plan) error {
	before := p.Tokens()
	opts := make(map[string]json.RawMessage, len(p.Request.Options)+1)
	for k, v := range p.Request.Options {
		opts[k] = cloneRaw(v)
	}
	if _, exists := opts["anthropic.cache"]; !exists {
		raw, _ := json.Marshal(c.cfg.TTL)
		opts["anthropic.cache"] = raw
	}
	p.Request.Options = opts
	p.Record(c.Name(), "layout", "", "sticky system/tools precede volatile history", before)
	return nil
}
