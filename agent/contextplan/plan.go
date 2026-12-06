// Package contextplan turns a model request into an explicit context
// pipeline: sections are measured, transforms explain every mutation, and
// the resulting plan is committed as a context_plan log entry.
package contextplan

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// Section is one measured part of a model request. Content is the
// model-visible payload for trace display; structured request data stays in
// Plan.Request while transforms rewrite it.
type Section struct {
	Name     string         `json:"name"`
	Priority int            `json:"priority"`
	Sticky   bool           `json:"sticky"`
	Content  []schema.Block `json:"content,omitempty"`
	Tokens   int64          `json:"tokens"`
}

// Budget bounds the input side of one request. Zero Window uses the catalog
// context size (or 170000 when unknown). TriggerFraction is the point where
// compaction starts; the hard input limit is the window minus explicit output
// reserves and a small reply margin.
type Budget struct {
	Window          int            `json:"window,omitempty"`
	ReserveOutput   int            `json:"reserve_output,omitempty"`
	MaxInputTokens  int            `json:"max_input_tokens,omitempty"`
	TriggerFraction float64        `json:"trigger_fraction,omitempty"`
	SectionLimits   map[string]int `json:"section_limits,omitempty"`
}

func (b Budget) normalized() Budget {
	if b.TriggerFraction <= 0 {
		b.TriggerFraction = 0.85
	}
	return b
}

// WindowTokens is the effective context window.
func (b Budget) WindowTokens(m catalog.Model) int64 {
	if b.Window > 0 {
		return int64(b.Window)
	}
	if m.Context > 0 {
		return int64(m.Context)
	}
	return 170000
}

// InputLimit is the hard input budget for req.
func (b Budget) InputLimit(m catalog.Model, req *model.Request) int64 {
	window := b.WindowTokens(m)
	reserve := int64(b.ReserveOutput)
	if req != nil && req.MaxOutputTokens > 0 {
		reserve += int64(req.MaxOutputTokens)
	}
	if reserve == 0 {
		reserve = window / 20
	}
	limit := window - reserve
	if b.MaxInputTokens > 0 && int64(b.MaxInputTokens) < limit {
		limit = int64(b.MaxInputTokens)
	}
	if limit < 0 {
		return 0
	}
	return limit
}

// TriggerLimit is where lossless compaction should start.
func (b Budget) TriggerLimit(m catalog.Model, req *model.Request) int64 {
	window := b.WindowTokens(m)
	reserve := int64(b.ReserveOutput)
	if req != nil && req.MaxOutputTokens > 0 {
		reserve += int64(req.MaxOutputTokens)
	}
	trigger := int64(float64(window)*b.normalized().TriggerFraction) - reserve - window/20
	if b.MaxInputTokens > 0 && int64(b.MaxInputTokens) < trigger {
		trigger = int64(b.MaxInputTokens)
	}
	if trigger < 0 {
		return 0
	}
	return trigger
}

// Decision is one transform's auditable effect.
type Decision struct {
	Transform    string `json:"transform"`
	Action       string `json:"action"`
	Section      string `json:"section,omitempty"`
	Detail       string `json:"detail,omitempty"`
	TokensBefore int64  `json:"tokens_before"`
	TokensAfter  int64  `json:"tokens_after"`
}

// Plan is the explicit context assembly plan for one model request.
type Plan struct {
	Model    catalog.Model `json:"model"`
	Sections []Section     `json:"sections"`
	Budget   Budget        `json:"budget"`
	Trace    []Decision    `json:"trace"`

	// Request is the working copy transforms rewrite. Entries are log entries
	// transforms must commit atomically with the model reply.
	Request model.Request `json:"-"`
	Entries []log.Entry   `json:"-"`

	original  []schema.Message
	estimator model.TokenEstimator
}

func cloneRaw(raw json.RawMessage) json.RawMessage {
	return append(json.RawMessage(nil), raw...)
}

func cloneBlock(b schema.Block) schema.Block {
	out := b
	out.Data = append([]byte(nil), b.Data...)
	out.Input = cloneRaw(b.Input)
	if len(b.Content) > 0 {
		out.Content = make([]schema.Block, len(b.Content))
		for i := range b.Content {
			out.Content[i] = cloneBlock(b.Content[i])
		}
	}
	if len(b.ProviderMeta) > 0 {
		out.ProviderMeta = make(map[string]json.RawMessage, len(b.ProviderMeta))
		for k, v := range b.ProviderMeta {
			out.ProviderMeta[k] = cloneRaw(v)
		}
	}
	return out
}

// CloneRequest deep-copies req for middleware-safe rewriting.
func CloneRequest(req *model.Request) model.Request {
	if req == nil {
		return model.Request{}
	}
	out := *req
	out.Messages = make([]schema.Message, len(req.Messages))
	for i, m := range req.Messages {
		out.Messages[i] = m
		out.Messages[i].Content = make([]schema.Block, len(m.Content))
		for j, b := range m.Content {
			out.Messages[i].Content[j] = cloneBlock(b)
		}
	}
	out.Tools = append([]model.ToolDef(nil), req.Tools...)
	for i := range out.Tools {
		out.Tools[i].InputSchema = cloneRaw(out.Tools[i].InputSchema)
	}
	out.Stop = append([]string(nil), req.Stop...)
	if req.Thinking != nil {
		th := *req.Thinking
		out.Thinking = &th
	}
	if req.ResponseFormat != nil {
		rf := *req.ResponseFormat
		rf.Schema = cloneRaw(rf.Schema)
		out.ResponseFormat = &rf
	}
	if len(req.Options) > 0 {
		out.Options = make(map[string]json.RawMessage, len(req.Options))
		for k, v := range req.Options {
			out.Options[k] = cloneRaw(v)
		}
	}
	return out
}

func slug(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		ok := r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
		if ok {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('_')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "_")
}

func systemSections(system string) []Section {
	if strings.TrimSpace(system) == "" {
		return nil
	}
	type part struct{ name, text string }
	parts := []part{{name: "system.base"}}
	cur := 0
	for _, line := range strings.SplitAfter(system, "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "## ") && strings.TrimSpace(parts[cur].text) != "" {
			name := slug(strings.TrimSpace(strings.TrimPrefix(trim, "## ")))
			if name == "" {
				name = fmt.Sprintf("section_%d", len(parts))
			}
			parts = append(parts, part{name: "system." + name})
			cur++
		}
		parts[cur].text += line
	}
	out := make([]Section, 0, len(parts))
	for i, p := range parts {
		if strings.TrimSpace(p.text) == "" {
			continue
		}
		priority := 100 - i
		if priority < 80 {
			priority = 80
		}
		out = append(out, Section{Name: p.name, Priority: priority, Sticky: true,
			Content: []schema.Block{{Type: schema.BlockText, Text: p.text}}})
	}
	return out
}

func measureSections(req *model.Request) []Section {
	out := systemSections(req.System)
	for i := range out {
		out[i].Tokens = tokens.Blocks(out[i].Content)
	}
	var toolText strings.Builder
	var toolTokens int64
	for _, t := range req.Tools {
		toolText.WriteString(t.Name)
		toolText.WriteByte('\n')
		toolTokens += tokens.Tool(t.Name, t.Description, t.InputSchema)
	}
	if len(req.Tools) > 0 {
		out = append(out, Section{Name: "tools", Priority: 95, Sticky: true, Tokens: toolTokens,
			Content: []schema.Block{{Type: schema.BlockText, Text: toolText.String()}}})
	}
	var content []schema.Block
	for _, m := range req.Messages {
		content = append(content, m.Content...)
	}
	if len(req.Messages) > 0 {
		out = append(out, Section{Name: "history", Priority: 10, Tokens: tokens.Messages(req.Messages), Content: content})
	}
	return out
}

// NewPlan copies req and derives its initial measured sections.
func NewPlan(req *model.Request, m catalog.Model, budget Budget, estimator ...model.TokenEstimator) *Plan {
	cp := CloneRequest(req)
	original := CloneRequest(req).Messages
	p := &Plan{Model: m, Budget: budget.normalized(), Request: cp, original: original}
	if len(estimator) > 0 {
		p.estimator = estimator[0]
	}
	p.Measure()
	return p
}

// Measure refreshes section token accounting from the working request.
func (p *Plan) Measure() {
	p.Sections = measureSections(&p.Request)
}

// Tokens is the current estimated input size.
func (p *Plan) Tokens() int64 {
	if p.estimator != nil {
		if n := p.estimator.EstimateTokens(&p.Request); n >= 0 {
			return n
		}
	}
	n := tokens.Text(p.Request.System) + tokens.Messages(p.Request.Messages)
	for _, t := range p.Request.Tools {
		n += tokens.Tool(t.Name, t.Description, t.InputSchema)
	}
	return n
}

// Record appends an auditable transform decision.
func (p *Plan) Record(transform, action, section, detail string, before int64) {
	p.Measure()
	p.Trace = append(p.Trace, Decision{Transform: transform, Action: action, Section: section, Detail: detail,
		TokensBefore: before, TokensAfter: p.Tokens()})
}

// FinalRequest returns a deep copy of the transformed request.
func (p *Plan) FinalRequest() *model.Request {
	cp := CloneRequest(&p.Request)
	return &cp
}

// Transform is one explicit context pipeline stage.
type Transform interface {
	Name() string
	Apply(ctx context.Context, p *Plan) error
}

// TransformFunc adapts a function to Transform.
type TransformFunc struct {
	TransformName string
	Fn            func(ctx context.Context, p *Plan) error
}

// Name implements Transform.
func (t TransformFunc) Name() string { return t.TransformName }

// Apply implements Transform.
func (t TransformFunc) Apply(ctx context.Context, p *Plan) error {
	if t.Fn == nil {
		return nil
	}
	return t.Fn(ctx, p)
}

// EntryData is the serializable context_plan entry payload.
type EntryData struct {
	Model       catalog.Model `json:"model"`
	Sections    []Section     `json:"sections"`
	Budget      Budget        `json:"budget"`
	Trace       []Decision    `json:"trace"`
	TotalTokens int64         `json:"total_tokens"`
	InputLimit  int64         `json:"input_limit"`
}

// ContextPlan is the log entry type written for every successful planned
// model request.
var ContextPlan = log.Register[EntryData]("agent.context_plan", func(v EntryData) error {
	if v.TotalTokens < 0 || v.InputLimit < 0 {
		return fmt.Errorf("negative token count")
	}
	return nil
})

// Entry returns the log entry for p.
func (p *Plan) Entry() (log.Entry, error) {
	p.Measure()
	sections := append([]Section(nil), p.Sections...)
	for i := range sections {
		// The log already stores the conversation once. A plan is accounting
		// and decision metadata, not a second copy of every prompt and message.
		sections[i].Content = nil
	}
	return ContextPlan.New(EntryData{Model: p.Model, Sections: sections,
		Budget: p.Budget, Trace: append([]Decision(nil), p.Trace...), TotalTokens: p.Tokens(),
		InputLimit: p.Budget.InputLimit(p.Model, &p.Request)})
}

// Config configures the middleware form of the pipeline.
type Config struct {
	Model      catalog.Model
	Catalog    catalog.Catalog
	Budget     Budget
	Transforms []Transform
	// Estimator is an optional provider/tokenizer counter. Section sizes stay
	// deterministic estimates; total budget decisions use it when present.
	Estimator model.TokenEstimator
}

type middleware struct{ cfg Config }

// Middleware runs transforms on a copy of every model request and commits
// their entries plus a context_plan entry atomically with the model reply.
func Middleware(cfg Config) agent.Middleware { return middleware{cfg: cfg} }

func (middleware) Name() string { return "context_pipeline" }

func (m middleware) catalogModel(ctx context.Context) catalog.Model {
	if m.cfg.Model.Provider != "" && m.cfg.Model.ID != "" {
		return m.cfg.Model
	}
	cat := m.cfg.Catalog
	if cat == nil {
		cat = catalog.DefaultCatalog()
	}
	if rt := agent.RuntimeOf(ctx); rt != nil && rt.Model != "" {
		if cm, ok := cat.Lookup(rt.Model); ok {
			return cm
		}
	}
	return m.cfg.Model
}

func (m middleware) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		p := NewPlan(req, m.catalogModel(ctx), m.cfg.Budget, m.cfg.Estimator)
		for _, t := range m.cfg.Transforms {
			if t == nil {
				continue
			}
			if err := t.Apply(ctx, p); err != nil {
				return nil, fmt.Errorf("context pipeline %s: %w", t.Name(), err)
			}
		}
		final := p.FinalRequest()
		resp, err := next(ctx, final)
		if err != nil || resp == nil {
			return resp, err
		}
		resp.Entries = append(resp.Entries, p.Entries...)
		e, err := p.Entry()
		if err != nil {
			return nil, err
		}
		resp.Entries = append(resp.Entries, e)
		return resp, nil
	}
}
