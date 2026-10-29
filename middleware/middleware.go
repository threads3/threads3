// Package middleware holds the built-in runtime middleware (see
// runtime.Middleware for the hook contract) and a declarative,
// JSON-serializable Config that builds them — so hosts (the platform
// builder, settings files) can version, diff and audit an agent's
// middleware like any other configuration.
//
// Built-ins:
//   - ToolLimit      — per-tool call limits per run / per task, with a
//     message that tells the model to finish with what it has.
//   - ToolRetry      — retries transient tool failures (read-only tools by
//     default) with backoff.
//   - ClearToolResults — context editing: once the request grows past a
//     trigger, older tool outputs are replaced by a short note (the
//     stored history is untouched; only the request is edited).
//   - DynamicPrompt  — appends request-time instructions.
//   - ToolSelector   — lets a (small) model pick the relevant tools when an
//     agent has many.
package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// ——— ToolLimit ———

// ToolLimit caps how often tools may run. Keys are tool names or globs
// ("api__crm__*"); "*" is the default. A call over a limit is not
// executed: the model gets an error result asking it to finish.
type ToolLimit struct {
	PerRun  map[string]int `json:"per_run,omitempty"`
	PerTask map[string]int `json:"per_task,omitempty"`
}

func (ToolLimit) Name() string { return "tool_limit" }

// limitFor picks the most specific matching limit (exact > glob > "*").
func limitFor(m map[string]int, name string) (int, string, bool) {
	if n, ok := m[name]; ok {
		return n, name, true
	}
	best, bestKey := 0, ""
	for k, n := range m {
		if k == "*" || k == name {
			continue
		}
		if ok, _ := path.Match(k, name); ok && len(k) > len(bestKey) {
			best, bestKey = n, k
		}
	}
	if bestKey != "" {
		return best, bestKey, true
	}
	if n, ok := m["*"]; ok {
		return n, "*", true
	}
	return 0, "", false
}

// countMatching sums prior calls of the tools a limit key covers.
func countMatching(prior map[string]int, key, name string) int {
	if key == name {
		return prior[name]
	}
	n := 0
	for t, c := range prior {
		if key == "*" {
			if t == name {
				n += c
			}
			continue
		}
		if ok, _ := path.Match(key, t); ok {
			n += c
		}
	}
	return n
}

func (l ToolLimit) WrapToolCall(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
	for _, lim := range []struct {
		m     map[string]int
		prior map[string]int
		scope string
	}{{l.PerRun, c.Prior.Run, "this run"}, {l.PerTask, c.Prior.Task, "this conversation"}} {
		n, key, ok := limitFor(lim.m, c.Spec.Name)
		if !ok {
			continue
		}
		if used := countMatching(lim.prior, key, c.Spec.Name); used >= n {
			c.Note(l.Name(), fmt.Sprintf("%s blocked: %d/%d calls in %s", c.Spec.Name, used, n, lim.scope))
			return tool.TextResult(fmt.Sprintf("tool call limit reached: %s may be called at most %d times in %s. "+
				"Do not call it again; finish the task with the information you already have.", c.Spec.Name, n, lim.scope), true), nil
		}
	}
	return next(ctx)
}

// ——— ToolRetry ———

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

func (ToolRetry) Name() string { return "tool_retry" }

var transientRe = regexp.MustCompile(`(?i)timeout|timed out|temporar|unavailable|rate.?limit|too many requests|\b429\b|\b50[234]\b|connection (reset|refused)|\bEOF\b|try again`)

func (r ToolRetry) applies(spec tool.Spec) bool {
	if len(r.Tools) == 0 {
		return spec.Effect == tool.EffectReadOnly
	}
	for _, g := range r.Tools {
		if ok, _ := path.Match(g, spec.Name); ok {
			return true
		}
	}
	return false
}

func resultText(res tool.Result) string {
	var b strings.Builder
	for _, bl := range res.Content {
		b.WriteString(bl.Text)
	}
	return b.String()
}

func (r ToolRetry) WrapToolCall(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
	if !r.applies(c.Spec) {
		return next(ctx)
	}
	max := r.MaxRetries
	if max <= 0 {
		max = 2
	}
	wait := r.Backoff
	if wait <= 0 && r.BackoffMS > 0 {
		wait = time.Duration(r.BackoffMS) * time.Millisecond
	}
	if wait <= 0 {
		wait = time.Second
	}
	for i := 0; ; i++ {
		res, err := next(ctx)
		retryable := err != nil || (res.IsError && (r.OnAnyError || transientRe.MatchString(resultText(res))))
		if !retryable || i >= max || ctx.Err() != nil {
			if i > 0 {
				c.Note(r.Name(), fmt.Sprintf("%s retried %d time(s)", c.Spec.Name, i))
			}
			return res, err
		}
		select {
		case <-ctx.Done():
			return res, err
		case <-time.After(wait << i):
		}
	}
}

// ——— ClearToolResults ———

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

func (ClearToolResults) Name() string { return "clear_tool_results" }

const clearedNote = "[earlier tool output cleared to save context — call the tool again if you still need it]"

func estTokens(req *model.Request) int {
	n := len(req.System)
	for _, m := range req.Messages {
		for _, b := range m.Content {
			n += len(b.Text) + len(b.Thinking) + len(b.Input)
			for _, c := range b.Content {
				n += len(c.Text) + len(c.Data)/4
			}
		}
	}
	return n / 4
}

func (cl ClearToolResults) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	trigger, keep := cl.Trigger, cl.Keep
	if cl.TriggerFraction > 0 && c.Capabilities.MaxContext > 0 {
		trigger = int(float64(c.Capabilities.MaxContext) * cl.TriggerFraction)
	}
	if trigger <= 0 {
		trigger = 60000
	}
	if keep <= 0 {
		keep = 3
	}
	req := c.Request
	before := estTokens(req)
	if before <= trigger {
		return nil
	}
	names := map[string]string{}
	type pos struct{ m, b int }
	var results []pos
	for mi, m := range req.Messages {
		for bi, b := range m.Content {
			switch b.Type {
			case schema.BlockToolUse:
				names[b.ToolCallID] = b.ToolName
			case schema.BlockToolResult:
				results = append(results, pos{mi, bi})
			}
		}
	}
	if len(results) <= keep {
		return nil
	}
	cleared := 0
	msgs := append([]schema.Message(nil), req.Messages...)
	copied := map[int]bool{}
	for _, p := range results[:len(results)-keep] {
		b := msgs[p.m].Content[p.b]
		if excluded(cl.Exclude, names[b.ToolCallID]) || (len(b.Content) == 1 && (b.Content[0].Text == clearedNote || strings.HasPrefix(b.Content[0].Text, "[earlier tool output condensed"))) {
			continue
		}
		if !copied[p.m] { // copy-on-write: the stored history must not change
			msgs[p.m].Content = append([]schema.Block(nil), msgs[p.m].Content...)
			copied[p.m] = true
		}
		repl := clearedNote
		if cl.PreviewLines > 0 && len(b.Content) > 0 {
			repl = headTailPreview(b.Content[0].Text, cl.PreviewLines)
		}
		b.Content = []schema.Block{{Type: schema.BlockText, Text: repl}}
		msgs[p.m].Content[p.b] = b
		cleared++
	}
	if cleared == 0 {
		return nil
	}
	req.Messages = msgs
	c.Note(cl.Name(), fmt.Sprintf("cleared %d older tool result(s): ~%d → ~%d tokens", cleared, before, estTokens(req)))
	return nil
}

func excluded(globs []string, name string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}
	return false
}

// ——— DynamicPrompt ———

// DynamicPrompt appends request-time instructions to the system prompt.
// Func must be deterministic in its input (see runtime.Middleware).
type DynamicPrompt struct {
	Label string
	Func  func(c *runtime.ModelCall) string
}

func (d DynamicPrompt) Name() string {
	if d.Label != "" {
		return d.Label
	}
	return "dynamic_prompt"
}

func (d DynamicPrompt) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	if d.Func == nil {
		return nil
	}
	if s := strings.TrimSpace(d.Func(c)); s != "" {
		c.Request.System = strings.TrimRight(c.Request.System, "\n") + "\n\n" + s
	}
	return nil
}

// ——— ToolSelector ———

// ToolSelector asks Model which tools matter for the latest user message
// when the request carries more than Threshold tools, and sends only
// those (plus Always). The pick is cached per run and user message, so a
// turn's follow-up calls see the same tools; any failure keeps every tool.
type ToolSelector struct {
	Model     model.Model
	Threshold int      // default 15
	Max       int      // tools kept; default 8
	Always    []string // never removed (globs)
	cache     *selCache
}

type selCache struct {
	mu sync.Mutex
	m  map[string][]string
}

// NewToolSelector returns a selector with its cache.
func NewToolSelector(m model.Model, threshold, max int, always []string) *ToolSelector {
	return &ToolSelector{Model: m, Threshold: threshold, Max: max, Always: always, cache: &selCache{m: map[string][]string{}}}
}

func (*ToolSelector) Name() string { return "tool_selector" }

func lastUserText(msgs []schema.Message) (string, int) {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != schema.RoleUser {
			continue
		}
		var b strings.Builder
		for _, bl := range msgs[i].Content {
			if bl.Type == schema.BlockText {
				b.WriteString(bl.Text)
			}
		}
		if s := strings.TrimSpace(b.String()); s != "" {
			return s, i
		}
	}
	return "", -1
}

func (s *ToolSelector) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	threshold, max := s.Threshold, s.Max
	if threshold <= 0 {
		threshold = 15
	}
	if max <= 0 {
		max = 8
	}
	req := c.Request
	if s.Model == nil || len(req.Tools) <= threshold || req.ToolChoice == "none" {
		return nil
	}
	q, at := lastUserText(req.Messages)
	if q == "" {
		return nil
	}
	key := fmt.Sprintf("%s#%d", c.RunID, at)
	if s.cache == nil {
		s.cache = &selCache{m: map[string][]string{}}
	}
	s.cache.mu.Lock()
	picked, ok := s.cache.m[key]
	s.cache.mu.Unlock()
	if !ok {
		var list strings.Builder
		for _, t := range req.Tools {
			d := t.Description
			if r := []rune(d); len(r) > 160 {
				d = string(r[:160])
			}
			fmt.Fprintf(&list, "- %s: %s\n", t.Name, d)
		}
		sreq := &model.Request{
			System:     "You select tools for an AI agent. Reply with a JSON array of tool names only, most relevant first.",
			ToolChoice: "none", MaxOutputTokens: 400,
			Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText,
				Text: fmt.Sprintf("User request:\n%s\n\nAvailable tools:\n%s\nPick at most %d tools that could help.", q, list.String(), max)}}}},
		}
		tctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		st, err := s.Model.Stream(tctx, sreq)
		if err != nil {
			return err
		}
		msg, err := model.Collect(st, nil)
		if err != nil {
			return err
		}
		var txt strings.Builder
		for _, b := range msg.Content {
			txt.WriteString(b.Text)
		}
		raw := txt.String()
		if i, j := strings.Index(raw, "["), strings.LastIndex(raw, "]"); i >= 0 && j > i {
			raw = raw[i : j+1]
		}
		if err := json.Unmarshal([]byte(raw), &picked); err != nil {
			return fmt.Errorf("selector reply is not a JSON array")
		}
		s.cache.mu.Lock()
		if len(s.cache.m) > 1000 {
			s.cache.m = map[string][]string{}
		}
		s.cache.m[key] = picked
		s.cache.mu.Unlock()
	}
	keep := map[string]bool{}
	for i, n := range picked {
		if i < max {
			keep[n] = true
		}
	}
	var out []model.ToolDef
	for _, t := range req.Tools {
		if keep[t.Name] || excluded(s.Always, t.Name) || (c.Definition.Output != nil && t.Name == outputName(c)) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil
	}
	names := make([]string, len(out))
	for i, t := range out {
		names[i] = t.Name
	}
	sort.Strings(names)
	c.Note(s.Name(), fmt.Sprintf("kept %d of %d tools: %s", len(out), len(req.Tools), strings.Join(names, ", ")))
	req.Tools = out
	return nil
}

func outputName(c *runtime.ModelCall) string {
	if c.Definition.Output.Name != "" {
		return c.Definition.Output.Name
	}
	return agent.OutputName
}

// ——— ModelLimit ———

// ModelLimit caps model calls per conversation (task): once PerTask calls
// were made, the next turn ends the run with Message instead of calling
// the model. The count lives in the durable middleware state, so it
// survives restarts and spans the conversation's runs.
type ModelLimit struct {
	PerTask int    `json:"per_task"`
	Message string `json:"message,omitempty"`
}

func (ModelLimit) Name() string { return "model_limit" }
func (ModelLimit) UsesState()   {}

func (l ModelLimit) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	if l.PerTask <= 0 {
		return nil
	}
	n, _ := modelCalls.Get(c.State)
	if n >= l.PerTask {
		msg := l.Message
		if msg == "" {
			msg = fmt.Sprintf("本次会话的模型调用次数已达上限（%d 次），请开启新会话继续。", l.PerTask)
		}
		c.Finish(l.Name(), msg)
		return nil
	}
	return modelCalls.Update(c.State, 1)
}

// modelCalls counts a task's model calls (deltas; older conversations
// stored the running total with Set, which the fold starts from).
var modelCalls = runtime.NewReducedKey("model_limit", "calls", runtime.ReduceSum[int]())
