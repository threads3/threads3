// Package trace turns a run's events, context manifests and child runs into
// a waterfall of spans (model calls, tool calls, approval waits, sub-agent
// runs, compactions, graph nodes) with timings relative to the root run.
package trace

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/i18n"
	"github.com/threads3/threads3/policy"

	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// knowledgeTrace is knowledge.EventTrace (kept here: trace does not import knowledge).
const knowledgeTrace = "knowledge.trace"

const maxDepth = 4

// Span is one bar of the waterfall. Offsets are milliseconds from the root
// run's creation.
type Span struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"` // model | tool | approval | child | compact | graph | hook | handoff
	Name    string `json:"name"`
	StartMS int64  `json:"start_ms"`
	EndMS   int64  `json:"end_ms"`
	Status  string `json:"status,omitempty"`
	CallID  string `json:"call_id,omitempty"`
	Turn    int    `json:"turn,omitempty"`
	Seq     int64  `json:"message_seq,omitempty"`
	RunID   string `json:"run_id,omitempty"`
	// Run is the run that owns the span (for loading its messages and calls).
	Run      string         `json:"run"`
	Detail   map[string]any `json:"detail,omitempty"`
	Children []Span         `json:"children,omitempty"`
}

// Trace is the waterfall of one run (children nested inside their tool span).
type Trace struct {
	RunID      string       `json:"run_id"`
	Agent      string       `json:"agent"`
	Status     string       `json:"status"`
	StartedAt  time.Time    `json:"started_at"`
	WallMS     int64        `json:"wall_ms"`
	ActiveMS   int64        `json:"active_ms"`
	Usage      schema.Usage `json:"usage"`
	ModelCalls int          `json:"model_calls"`
	ToolCalls  int          `json:"tool_calls"`
	HookCalls  int          `json:"hook_calls"`
	Spans      []Span       `json:"spans"`
	Messages   int          `json:"messages"`
	Graph      *FlowGraph   `json:"graph,omitempty"`
	// Error is why a failed run failed (a run can fail before any step,
	// e.g. a model that refuses the request: the waterfall is then empty).
	Error *TraceError `json:"error,omitempty"`
}

// TraceError is a failed run's error, as shown to editors.
type TraceError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// FlowGraph is the run's execution graph as it was persisted: the middleware
// chain recorded by the middleware.chain event, plus the kernel facts the
// graph needs (policy, tools, sandbox) from the run's stored definition —
// never the agent's current draft.
type FlowGraph struct {
	Digest     string              `json:"digest,omitempty"`
	Chain      []engine.ChainEntry `json:"chain,omitempty"`
	Warnings   []string            `json:"warnings,omitempty"`
	Model      string              `json:"model,omitempty"`
	Fallbacks  int                 `json:"fallbacks,omitempty"`
	MaxTurns   int                 `json:"max_turns,omitempty"`
	PolicyMode string              `json:"policy_mode,omitempty"`
	AlwaysAsk  []string            `json:"always_ask,omitempty"`
	WebAccess  string              `json:"web_access,omitempty"` // ask | any | list, derived from the compiled rules
	Tools      []string            `json:"tools,omitempty"`
	Sandbox    string              `json:"sandbox,omitempty"`
	Network    bool                `json:"sandbox_network,omitempty"`
	Env        string              `json:"environment,omitempty"`
	GuardPre   int                 `json:"guard_pre,omitempty"`
	GuardPost  int                 `json:"guard_post,omitempty"`
}

// flowGraph assembles the graph facts from the stored run definition and the
// chain the run recorded (nil for definitions with no middleware).
func flowGraph(def agent.Definition, chain *engine.ChainInfo) *FlowGraph {
	g := &FlowGraph{
		Model:      def.Model,
		Fallbacks:  len(def.FallbackModels),
		PolicyMode: string(def.Policy.Mode),
		Sandbox:    string(def.Sandbox),
		Network:    def.SandboxNetwork,
		Env:        def.Environment,
		Tools:      append([]string(nil), def.Tools...),
	}
	g.MaxTurns = def.Budget.MaxTurns
	allowFetch, allowSearch := false, false
	for _, r := range def.Policy.Rules {
		switch {
		case r.Decision == policy.DecisionAsk && !strings.Contains(r.Tool, ":"):
			g.AlwaysAsk = append(g.AlwaysAsk, r.Tool)
		case r.Decision == policy.DecisionAllow && r.Tool == "web_fetch:new_domain":
			allowFetch = true
		case r.Decision == policy.DecisionAllow && r.Tool == "web_search:query":
			allowSearch = true
		}
	}
	switch {
	case allowSearch:
		g.WebAccess = "any"
	case allowFetch:
		g.WebAccess = "list"
	default:
		g.WebAccess = "ask"
	}
	var p hooks.Policy
	if raw, ok := def.Extensions[hooks.DefinitionExtension]; ok && json.Unmarshal(raw, &p) == nil {
		for _, r := range p.Rules {
			if r.Disabled {
				continue
			}
			if r.Event == "pre" {
				g.GuardPre++
			} else if r.Event == "post" {
				g.GuardPost++
			}
		}
	}
	if chain != nil {
		g.Digest = chain.Digest
		g.Chain = chain.Entries
		g.Warnings = chain.Warnings
	}
	return g
}

// Service builds traces from an engine.
type Service struct {
	Engine *engine.Engine
}

// Build returns the trace of runID (scope comes from ctx).
func (s *Service) Build(ctx context.Context, runID string) (*Trace, error) {
	v, err := s.Engine.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	origin := v.Record.CreatedAt
	b := &builder{ctx: ctx, eng: s.Engine, origin: origin}
	spans, last := b.run(v, 0)
	if spans == nil {
		spans = []Span{} // "spans": [] — clients iterate it (a run failing before any step has none)
	}
	end := last
	if isTerminal(v.Record.Status) && v.Record.UpdatedAt.After(end) {
		end = v.Record.UpdatedAt
	}
	t := &Trace{
		RunID: runID, Agent: v.Record.Definition.Name, Status: v.Record.Status,
		StartedAt: origin, WallMS: end.Sub(origin).Milliseconds(),
		ActiveMS: v.Record.ActiveTime.Milliseconds(), Usage: v.Record.Usage,
		Spans: spans, Messages: len(v.Messages),
		Graph: flowGraph(v.Record.Definition, b.chain),
	}
	if e := v.Record.Error; e != nil && v.Record.Status == store.RunFailed {
		t.Error = &TraceError{Code: string(e.Code), Message: e.Message}
	}
	walk(spans, func(sp Span) {
		switch sp.Kind {
		case "model":
			t.ModelCalls++
		case "tool":
			t.ToolCalls++
		case "hook":
			t.HookCalls++
		}
	})
	return t, nil
}

func walk(spans []Span, f func(Span)) {
	for _, s := range spans {
		f(s)
		walk(s.Children, f)
	}
}

func isTerminal(status string) bool {
	switch status {
	case store.RunSucceeded, store.RunFailed, store.RunCancelled:
		return true
	}
	return false
}

type builder struct {
	ctx    context.Context
	eng    *engine.Engine
	origin time.Time
	chain  *engine.ChainInfo // the root run's middleware.chain event
}

func (b *builder) off(t time.Time) int64 {
	d := t.Sub(b.origin).Milliseconds()
	if d < 0 {
		return 0
	}
	return d
}

func readEvents(ctx context.Context, eng *engine.Engine, runID string) []schema.Event {
	// Replay is immediate; the deadline only bounds the wait on a live run.
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	ch, err := eng.Watch(ctx, runID, 0)
	if err != nil {
		return nil
	}
	var evs []schema.Event
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return evs
			}
			if !ev.Provisional {
				evs = append(evs, ev)
			}
		case <-ctx.Done():
			return evs
		}
	}
}

type msgData struct {
	Seq            int64         `json:"seq"`
	StopReason     string        `json:"stop_reason"`
	Model          string        `json:"model"`
	StartedAt      string        `json:"started_at"`
	DurationMS     int64         `json:"duration_ms"`
	Usage          *schema.Usage `json:"usage"`
	FallbackFrom   string        `json:"fallback_from"`
	FallbackReason string        `json:"fallback_reason"`
}

type toolData struct {
	CallID  string `json:"call_id"`
	Name    string `json:"name"`
	Attempt int    `json:"attempt"`
}

type approvalData struct {
	CallID   string `json:"call_id"`
	Name     string `json:"name"`
	Decision string `json:"decision"`
	Actor    string `json:"actor"`
}

type graphData struct {
	Node    string `json:"node"`
	StepKey string `json:"step_key"`
	Status  string `json:"status"`
	Error   string `json:"error"`
}

// hookNodeLabels and mwLabels name middleware spans; the names are
// English formats the host localizes (i18n, e.g. i18n/zh).
var hookNodeLabels = map[string]string{
	"before_agent":      "Run start",
	"before_model":      "Before model call",
	"after_model":       "After model call",
	"wrap_model_call":   "Around model call",
	"system_prompt":     "System prompt",
	"prepare_tool_call": "Tool input preparation",
	"before_tool_call":  "Before tool call",
	"wrap_tool_call":    "During tool call",
	"after_tool_call":   "After tool call",
	"after_agent":       "Run end",
}

var mwLabels = map[string]string{
	"keyword_reply":       "Keyword reply",
	"model_limit":         "Model call limit",
	"tool_selector":       "Tool selector",
	"tool_search":         "Tool search",
	"clear_tool_results":  "Clear old tool results",
	"reply_redact":        "Reply redaction",
	"reply_check":         "Reply check",
	"rubric":              "Rubric self-check",
	"truncate_args":       "Truncate old tool arguments",
	"compact_tool":        "Compact tool",
	"unsupported_content": "Unsupported content fallback",
	"tool_limit":          "Tool call limit",
	"tool_retry":          "Tool retry",
	"run_notify":          "Run notification",
	"pii":                 "PII masking",
	"dynamic_prompt":      "Dynamic prompt",
	"tool_guard":          "Tool guard",
	"skills":              "Skills (built-in capability)",
	"memory":              "Long-term memory (built-in capability)",
}

// label localizes a label of hookNodeLabels / mwLabels ("" = none).
func label(labels map[string]string, key string) string {
	if l := labels[key]; l != "" {
		return i18n.T(l)
	}
	return ""
}

var autoRuleIDRe = regexp.MustCompile(`^r_[a-z0-9]{4,12}$`)

func resolveRuleNames(def store.RunRecord) map[string]string {
	out := map[string]string{}
	raw, ok := def.Definition.Extensions[hooks.DefinitionExtension]
	if !ok {
		return out
	}
	var p hooks.Policy
	if json.Unmarshal(raw, &p) != nil {
		return out
	}
	for i, r := range p.Rules {
		if r.ID != "" {
			name := r.Name
			if name == "" {
				name = i18n.Sprintf("rule %d", i+1)
			}
			out[r.ID] = name
		}
	}
	return out
}

func cleanRuleName(matcher string, byID map[string]string) string {
	if n, ok := byID[matcher]; ok && n != "" {
		return n
	}
	if autoRuleIDRe.MatchString(matcher) {
		return i18n.Sprintf("rule %d", 1)
	}
	return matcher
}

// run builds the spans of one run and returns the time of its last event.
func (b *builder) run(v engine.RunView, depth int) ([]Span, time.Time) {
	t := newRunTrace(b, v, depth)
	for _, ev := range readEvents(b.ctx, b.eng, t.runID) {
		t.event(ev)
	}
	t.finish()
	b.nestChildren(t, v, depth)
	for i := range t.spans {
		if t.spans[i].Run == "" {
			t.spans[i].Run = t.runID
		}
	}
	sort.SliceStable(t.spans, func(i, j int) bool { return t.spans[i].StartMS < t.spans[j].StartMS })
	return t.spans, t.last
}

// pendingMW is a middleware note waiting for its model span.
type pendingMW struct {
	d  map[string]any
	at time.Time
}

// runTrace is the state of building one run's spans from its events.
type runTrace struct {
	b         *builder
	runID     string
	depth     int
	manByTurn map[int]store.ManifestRecord
	calls     map[string]store.CallRecord
	ruleNames map[string]string
	names     map[string]string // call id → tool name

	spans      []Span
	last, prev time.Time
	turn       int
	started    map[string]time.Time
	proposed   map[string]time.Time
	unstarted  []string // proposed calls without a tool span yet, in order
	apprReq    map[string]time.Time
	graphStart map[string]time.Time
	compact    time.Time      // context.compacting time, zero when none
	open       map[string]int // call id → index in spans, for tool spans still running

	// raw model exchanges (model.io) precede the span they belong to
	ioTurn, ioCompact []string
	ioGraph           map[string][]string

	mwModel          []pendingMW // middleware notes waiting for their model span
	chainWarn        []string    // agentkit.LintChain findings (middleware.chain)
	hookSeq          int
	pendingCallNotes map[string][]map[string]any
	graphRetries     map[string][]map[string]any
	graphCached      map[string]bool
}

func newRunTrace(b *builder, v engine.RunView, depth int) *runTrace {
	t := &runTrace{b: b, runID: v.Record.ID, depth: depth, manByTurn: map[int]store.ManifestRecord{},
		calls: map[string]store.CallRecord{}, ruleNames: resolveRuleNames(v.Record), names: map[string]string{},
		last: v.Record.CreatedAt, prev: v.Record.CreatedAt,
		started: map[string]time.Time{}, proposed: map[string]time.Time{}, apprReq: map[string]time.Time{},
		graphStart: map[string]time.Time{}, open: map[string]int{}, ioGraph: map[string][]string{},
		pendingCallNotes: map[string][]map[string]any{}, graphRetries: map[string][]map[string]any{}, graphCached: map[string]bool{}}
	mans, _ := b.eng.Manifests(b.ctx, t.runID)
	for _, m := range mans {
		if m.Kind == "model" {
			t.manByTurn[m.Turn] = m
		}
	}
	for _, c := range v.Calls {
		t.calls[c.CallID] = c
		t.names[c.CallID] = c.Name
	}
	return t
}

func (t *runTrace) makeMW(d map[string]any, startMS, endMS int64) Span {
	t.hookSeq++
	hookNode, _ := d["hook"].(string)
	mw, _ := d["middleware"].(string)
	cid, _ := d["call_id"].(string)
	note, _ := d["note"].(string)
	hLabel := label(hookNodeLabels, hookNode)
	if hLabel == "" {
		hLabel = hookNode
	}
	rLabel := label(mwLabels, mw)
	if rLabel == "" {
		rLabel = mw
	}
	name := hLabel
	if rLabel != "" {
		name += " · " + rLabel
	}
	st := "succeeded"
	if strings.Contains(note, "blocked:") {
		st = "denied"
	} else if strings.HasPrefix(note, "error:") {
		st = "failed"
	}
	return Span{
		ID: t.runID + "#hk" + itoa(t.hookSeq), Kind: "hook", Name: name, CallID: cid,
		StartMS: startMS, EndMS: endMS, Status: st,
		Detail: map[string]any{
			"hook":       hookNode,
			"hook_label": hLabel,
			"middleware": mw,
			"rule":       rLabel,
			"tool":       t.names[cid],
			"output":     note,
			"decision":   d["decision"],
		},
	}
}

func (t *runTrace) attachCallNote(cid string, note map[string]any) {
	for i := len(t.spans) - 1; i >= 0; i-- {
		if t.spans[i].Kind == "tool" && t.spans[i].CallID == cid {
			if t.spans[i].Detail == nil {
				t.spans[i].Detail = map[string]any{}
			}
			notes, _ := t.spans[i].Detail["middleware"].([]map[string]any)
			t.spans[i].Detail["middleware"] = append(notes, note)
			return
		}
	}
}

// flushDeniedCalls gives proposed calls that were denied (never started)
// their zero-length tool span.
func (t *runTrace) flushDeniedCalls() {
	if len(t.unstarted) == 0 {
		return
	}
	var keep []string
	for _, cid := range t.unstarted {
		if _, ok := t.started[cid]; ok {
			continue
		}
		c, ok := t.calls[cid]
		if !ok || c.Status != store.CallDenied {
			keep = append(keep, cid)
			continue
		}
		pt := t.proposed[cid]
		t.started[cid] = pt
		det := map[string]any{"effect": c.Effect, "attempt": c.Attempt, "latency_ms": int64(0)}
		if ns := t.pendingCallNotes[cid]; len(ns) > 0 {
			det["middleware"] = ns
			delete(t.pendingCallNotes, cid)
		}
		t.spans = append(t.spans, Span{
			ID: cid, Kind: "tool", Name: c.Name, CallID: cid,
			StartMS: t.b.off(pt), EndMS: t.b.off(pt), Status: c.Status, Detail: det,
		})
	}
	t.unstarted = keep
}

// event folds one event into the spans.
func (t *runTrace) event(ev schema.Event) {
	at := ev.OccurredAt
	if at.After(t.last) {
		t.last = at
	}
	if ev.Type != schema.EventHookRan && ev.Type != schema.EventHookError && ev.Type != schema.EventToolProposed {
		t.flushDeniedCalls()
	}
	switch ev.Type {
	case schema.EventToolProposed:
		t.toolProposed(ev, at)
	case schema.EventHookRan, schema.EventHookError:
		t.hookRan(ev, at)
	case schema.EventMiddlewareApplied:
		t.middlewareApplied(ev, at)
	case schema.EventMiddlewareChain:
		t.middlewareChain(ev)
	case schema.EventMiddlewareTiming:
		t.middlewareTiming(ev, at)
	case schema.EventModelIO:
		t.modelIO(ev)
	case schema.EventMessageCompleted:
		t.messageCompleted(ev, at)
	case schema.EventToolStarted:
		t.toolStarted(ev, at)
	case schema.EventToolCompleted, schema.EventToolUnknown:
		if !t.toolCompleted(ev, at) {
			return // an unknown call: prev stays (as before the split)
		}
	case knowledgeTrace:
		t.knowledgeTrace(ev)
	case schema.EventApprovalRequested:
		var d approvalData
		_ = json.Unmarshal(ev.Data, &d)
		t.apprReq[d.CallID] = at
	case schema.EventApprovalResolved:
		t.approvalResolved(ev, at)
	case schema.EventContextCompacting:
		t.compact = at
	case schema.EventContextCompacted:
		t.contextCompacted(at)
	case engine.EventRunHandoff:
		t.handoff(ev, at)
	case schema.EventHistoryEdited:
		t.historyEdited(ev, at)
	case schema.EventGraphNodeStarted:
		var d graphData
		_ = json.Unmarshal(ev.Data, &d)
		t.graphStart[d.StepKey] = at
	case engine.EventGraphNodeRetry:
		var d map[string]any
		_ = json.Unmarshal(ev.Data, &d)
		if k, _ := d["step_key"].(string); k != "" {
			t.graphRetries[k] = append(t.graphRetries[k], d)
		}
	case engine.EventGraphNodeCached:
		var d map[string]any
		_ = json.Unmarshal(ev.Data, &d)
		if k, _ := d["step_key"].(string); k != "" {
			t.graphCached[k] = true
		}
	case schema.EventGraphNodeCompleted:
		t.graphNodeCompleted(ev, at)
	}
	t.prev = at
}

func (t *runTrace) toolProposed(ev schema.Event, at time.Time) {
	var d toolData
	_ = json.Unmarshal(ev.Data, &d)
	if d.CallID == "" {
		return
	}
	t.proposed[d.CallID] = at
	if d.Name != "" {
		t.names[d.CallID] = d.Name
	}
	t.unstarted = append(t.unstarted, d.CallID)
}

func (t *runTrace) hookRan(ev schema.Event, at time.Time) {
	var tr hooks.Trace
	if json.Unmarshal(ev.Data, &tr) != nil {
		return
	}
	t.hookSeq++
	hookNode := "before_tool_call"
	if tr.Event == hooks.EventPostToolUse {
		hookNode = "after_tool_call"
	}
	hLabel := label(hookNodeLabels, hookNode)
	rule := cleanRuleName(tr.Matcher, t.ruleNames)
	name := hLabel
	if rule != "" {
		name += " · " + rule
	}
	st := "succeeded"
	switch {
	case ev.Type == schema.EventHookError || tr.Err != "":
		st = "failed"
	case tr.Decision == "deny":
		st = "denied"
	case tr.Decision == "ask":
		st = "waiting"
	}
	endMS := t.b.off(at)
	startMS := max(endMS-tr.DurationMS, 0)
	outText := tr.Output
	if tr.Err != "" && outText == "" {
		outText = tr.Err
	}
	note := map[string]any{"middleware": rule, "hook": hookNode, "call_id": tr.CallID, "note": outText}
	if tr.CallID != "" {
		if _, ok := t.open[tr.CallID]; ok || t.started[tr.CallID] != (time.Time{}) {
			t.attachCallNote(tr.CallID, note)
		} else {
			t.pendingCallNotes[tr.CallID] = append(t.pendingCallNotes[tr.CallID], note)
		}
	}
	t.spans = append(t.spans, Span{
		ID: t.runID + "#hk" + itoa(t.hookSeq), Kind: "hook", Name: name, CallID: tr.CallID,
		StartMS: startMS, EndMS: endMS, Status: st,
		Detail: map[string]any{
			"hook":        hookNode,
			"hook_label":  hLabel,
			"rule":        rule,
			"tool":        t.names[tr.CallID],
			"decision":    tr.Decision,
			"output":      tr.Output,
			"error":       tr.Err,
			"duration_ms": tr.DurationMS,
		},
	})
}

func (t *runTrace) middlewareApplied(ev schema.Event, at time.Time) {
	var d map[string]any
	if json.Unmarshal(ev.Data, &d) != nil {
		return
	}
	if cid, _ := d["call_id"].(string); cid != "" {
		t.attachCallNote(cid, d)
		ms := t.b.off(at)
		t.spans = append(t.spans, t.makeMW(d, ms, ms))
		return
	}
	if hk, _ := d["hook"].(string); hk == "after_agent" {
		ms := t.b.off(at)
		t.spans = append(t.spans, t.makeMW(d, ms, ms))
		return
	}
	t.mwModel = append(t.mwModel, pendingMW{d: d, at: at})
}

func (t *runTrace) middlewareChain(ev schema.Event) {
	var d engine.ChainInfo
	if json.Unmarshal(ev.Data, &d) != nil {
		return
	}
	t.chainWarn = append(t.chainWarn, d.Warnings...)
	if t.depth == 0 {
		c := d
		t.b.chain = &c
	}
}

func (t *runTrace) middlewareTiming(ev schema.Event, at time.Time) {
	var d struct {
		TotalMS int64 `json:"total_ms"`
		Slow    []struct {
			Middleware, Hook string
			MS               int64
		} `json:"slow"`
	}
	if json.Unmarshal(ev.Data, &d) != nil {
		return
	}
	note := i18n.Sprintf("middleware took %d ms", d.TotalMS)
	var slow []string
	for _, sl := range d.Slow {
		slow = append(slow, fmt.Sprintf("%s/%s %d ms", sl.Middleware, sl.Hook, sl.MS))
	}
	if len(slow) > 0 {
		note += i18n.Sprintf("; slowest: %s", strings.Join(slow, i18n.T(", ")))
	}
	t.mwModel = append(t.mwModel, pendingMW{d: map[string]any{"middleware": "engine", "hook": "timing", "note": note,
		"decision": "timing", "total_ms": d.TotalMS}, at: at})
}

func (t *runTrace) modelIO(ev schema.Event) {
	var d struct{ ID, Kind, Node string }
	if json.Unmarshal(ev.Data, &d) != nil || d.ID == "" {
		return
	}
	switch d.Kind {
	case "graph":
		t.ioGraph[d.Node] = append(t.ioGraph[d.Node], d.ID)
	case "compact":
		t.ioCompact = append(t.ioCompact, d.ID)
	default:
		t.ioTurn = append(t.ioTurn, d.ID)
	}
}

func (t *runTrace) messageCompleted(ev schema.Event, at time.Time) {
	t.turn++
	var d msgData
	_ = json.Unmarshal(ev.Data, &d)
	start := t.prev
	if ts, err := time.Parse(time.RFC3339Nano, d.StartedAt); err == nil {
		start = ts
	}
	startMS, endMS := t.b.off(start), t.b.off(at)
	var afterMW []Span
	var noteList []map[string]any
	for _, pm := range t.mwModel {
		noteList = append(noteList, pm.d)
		hk, _ := pm.d["hook"].(string)
		if hk == "timing" {
			continue // diagnostics: a note on the model span, not a step of its own
		}
		if hk == "after_model" || hk == "wrap_model_call" {
			afterMW = append(afterMW, t.makeMW(pm.d, endMS, endMS))
		} else {
			t.spans = append(t.spans, t.makeMW(pm.d, startMS, startMS))
		}
	}
	t.mwModel = nil
	sp := Span{ID: t.runID + "#m" + itoa(t.turn), Kind: "model", Name: d.Model, Turn: t.turn, Seq: d.Seq,
		StartMS: startMS, EndMS: endMS, Status: "succeeded",
		Detail: map[string]any{"stop_reason": d.StopReason, "duration_ms": at.Sub(start).Milliseconds()}}
	if d.FallbackFrom != "" {
		sp.Detail["fallback_from"] = d.FallbackFrom
		sp.Detail["fallback_reason"] = d.FallbackReason
		sp.Name = i18n.Sprintf("fallback %s", sp.Name)
	}
	if d.Usage != nil {
		sp.Detail["usage"] = d.Usage
	}
	if len(t.ioTurn) > 0 {
		sp.Detail["model_io"] = t.ioTurn
		t.ioTurn = nil
	}
	if len(noteList) > 0 {
		sp.Detail["middleware"] = noteList
	}
	if m, ok := t.manByTurn[t.turn]; ok {
		sp.Detail["context"] = map[string]any{
			"messages": m.MessageCount, "est_tokens": m.EstTokens, "actual_input_tokens": m.ActualInputTokens,
			"kept_user_texts": m.KeptUserTexts, "dropped_user_texts": m.DroppedUserTexts,
			"strategy": m.StrategyVersion, "model": m.Model,
		}
		if sp.Name == "" {
			sp.Name = m.Model
		}
	}
	t.spans = append(t.spans, sp)
	t.spans = append(t.spans, afterMW...)
}

func (t *runTrace) toolStarted(ev schema.Event, at time.Time) {
	var d toolData
	_ = json.Unmarshal(ev.Data, &d)
	t.started[d.CallID] = at
	t.names[d.CallID] = d.Name
	c := t.calls[d.CallID]
	det := map[string]any{"effect": c.Effect, "attempt": d.Attempt}
	if ns := t.pendingCallNotes[d.CallID]; len(ns) > 0 {
		det["middleware"] = ns
		delete(t.pendingCallNotes, d.CallID)
	}
	t.open[d.CallID] = len(t.spans)
	t.spans = append(t.spans, Span{ID: d.CallID, Kind: "tool", Name: d.Name, CallID: d.CallID,
		StartMS: t.b.off(at), EndMS: t.b.off(at), Status: "running", Detail: det})
}

// toolCompleted closes the call's span; false when no span is open for it.
func (t *runTrace) toolCompleted(ev schema.Event, at time.Time) bool {
	var d toolData
	_ = json.Unmarshal(ev.Data, &d)
	i, ok := t.open[d.CallID]
	if !ok {
		return false
	}
	delete(t.open, d.CallID)
	t.spans[i].EndMS = t.b.off(at)
	t.spans[i].Status = t.calls[d.CallID].Status
	if t.spans[i].Status == "" || t.spans[i].Status == "dispatching" {
		t.spans[i].Status = "succeeded"
	}
	if ev.Type == schema.EventToolUnknown {
		t.spans[i].Status = "unknown"
	}
	t.spans[i].Detail["latency_ms"] = at.Sub(t.started[d.CallID]).Milliseconds()
	return true
}

// knowledgeTrace puts knowledge_search's retrieval stages (design 19 M5)
// on its span.
func (t *runTrace) knowledgeTrace(ev schema.Event) {
	var d map[string]any
	_ = json.Unmarshal(ev.Data, &d)
	cid, _ := d["call_id"].(string)
	if i, ok := t.open[cid]; ok {
		delete(d, "call_id")
		list, _ := t.spans[i].Detail["retrieval"].([]map[string]any)
		t.spans[i].Detail["retrieval"] = append(list, d)
	}
}

func (t *runTrace) approvalResolved(ev schema.Event, at time.Time) {
	var d approvalData
	_ = json.Unmarshal(ev.Data, &d)
	rq, ok := t.apprReq[d.CallID]
	if !ok {
		return
	}
	delete(t.apprReq, d.CallID)
	t.spans = append(t.spans, Span{ID: d.CallID + "#appr", Kind: "approval", Name: t.names[d.CallID], CallID: d.CallID,
		StartMS: t.b.off(rq), EndMS: t.b.off(at), Status: d.Decision,
		Detail: map[string]any{"decision": d.Decision, "actor": d.Actor, "wait_ms": at.Sub(rq).Milliseconds()}})
}

func (t *runTrace) contextCompacted(at time.Time) {
	if t.compact.IsZero() {
		t.compact = at
	}
	sp := Span{ID: t.runID + "#compact" + itoa(len(t.spans)), Kind: "compact", Name: i18n.T("Context compaction"),
		StartMS: t.b.off(t.compact), EndMS: t.b.off(at), Status: "succeeded"}
	if len(t.ioCompact) > 0 {
		sp.Detail = map[string]any{"model_io": t.ioCompact}
		t.ioCompact = nil
	}
	t.spans = append(t.spans, sp)
	t.compact = time.Time{}
}

// handoff (design 22 F4): the run ended by handing the conversation to
// another agent (from == runID), or it is that agent's run.
func (t *runTrace) handoff(ev schema.Event, at time.Time) {
	var d struct{ From, To, Agent string }
	_ = json.Unmarshal(ev.Data, &d)
	ms := t.b.off(at)
	sp := Span{ID: t.runID + "#handoff", Kind: "handoff", StartMS: ms, EndMS: ms, Status: "succeeded",
		Detail: map[string]any{"from": d.From, "to": d.To, "agent": d.Agent}}
	if d.From == t.runID {
		sp.Name, sp.RunID = i18n.Sprintf("handoff to %s", d.Agent), d.To
		sp.Detail["direction"] = "out"
	} else {
		sp.Name, sp.RunID = i18n.T("took over a handoff"), d.From
		sp.Detail["direction"] = "in"
	}
	t.spans = append(t.spans, sp)
}

func (t *runTrace) historyEdited(ev schema.Event, at time.Time) {
	var d map[string]any
	_ = json.Unmarshal(ev.Data, &d)
	mw, _ := d["middleware"].(string)
	name := i18n.T("middleware folded the history")
	if l := label(mwLabels, mw); l != "" {
		name = i18n.Sprintf("middleware folded the history (%s)", l)
	}
	ms := t.b.off(at)
	t.spans = append(t.spans, Span{ID: t.runID + "#histedit" + itoa(len(t.spans)), Kind: "compact", Name: name,
		StartMS: ms, EndMS: ms, Status: "succeeded", Detail: d})
}

func (t *runTrace) graphNodeCompleted(ev schema.Event, at time.Time) {
	var d graphData
	_ = json.Unmarshal(ev.Data, &d)
	st := t.graphStart[d.StepKey]
	if st.IsZero() {
		st = at
	}
	status := d.Status
	if status == "" {
		status = "succeeded"
	}
	gd := map[string]any{"step_key": d.StepKey, "error": d.Error}
	if r := t.graphRetries[d.StepKey]; len(r) > 0 {
		gd["retries"] = r // design 22 F1
		delete(t.graphRetries, d.StepKey)
	}
	if t.graphCached[d.StepKey] {
		gd["cached"] = true // design 22 F3
		delete(t.graphCached, d.StepKey)
	}
	if ids := t.ioGraph[d.Node]; len(ids) > 0 {
		gd["model_io"] = ids
		delete(t.ioGraph, d.Node)
	}
	t.spans = append(t.spans, Span{ID: t.runID + "#g" + d.StepKey, Kind: "graph", Name: d.Node, CallID: d.StepKey,
		StartMS: t.b.off(st), EndMS: t.b.off(at), Status: status, Detail: gd})
}

// finish closes what the events left open: denied calls, middleware notes
// without a model span, chain warnings, running tools, pending approvals.
func (t *runTrace) finish() {
	t.flushDeniedCalls()
	for _, pm := range t.mwModel {
		if pm.d["hook"] == "timing" {
			continue
		}
		ms := t.b.off(pm.at)
		t.spans = append(t.spans, t.makeMW(pm.d, ms, ms))
	}
	// chain warnings belong to the run's first model call
	for _, w := range t.chainWarn {
		note := map[string]any{"middleware": "engine", "hook": "chain_lint", "note": i18n.Sprintf("middleware chain check: %s", w), "decision": "lint"}
		i := slices.IndexFunc(t.spans, func(sp Span) bool { return sp.Kind == "model" })
		if i < 0 {
			t.spans = append(t.spans, t.makeMW(note, 0, 0))
			continue
		}
		notes, _ := t.spans[i].Detail["middleware"].([]map[string]any)
		t.spans[i].Detail["middleware"] = append(notes, note)
	}
	// Tool spans that never completed (live run): extend to the last event.
	for _, i := range t.open {
		t.spans[i].EndMS = t.b.off(t.last)
	}
	// Approvals still pending (the run is blocked on them): a waiting span up
	// to the last event, so the waterfall and the run graph show where it stopped.
	for _, cid := range slices.Sorted(maps.Keys(t.apprReq)) {
		rq := t.apprReq[cid]
		end := t.last
		if end.Before(rq) {
			end = rq
		}
		t.spans = append(t.spans, Span{ID: cid + "#appr", Kind: "approval", Name: t.names[cid], CallID: cid,
			StartMS: t.b.off(rq), EndMS: t.b.off(end), Status: "waiting",
			Detail: map[string]any{"wait_ms": end.Sub(rq).Milliseconds()}})
	}
}

// nestChildren nests sub-agent runs inside the tool span that started them.
func (b *builder) nestChildren(t *runTrace, v engine.RunView, depth int) {
	if depth >= maxDepth {
		return
	}
	for _, ch := range v.Children {
		cv, err := b.eng.Get(b.ctx, ch.RunID)
		if err != nil {
			continue
		}
		cs, clast := b.run(cv, depth+1)
		if clast.After(t.last) {
			t.last = clast
		}
		end := clast
		if isTerminal(cv.Record.Status) && cv.Record.UpdatedAt.After(end) {
			end = cv.Record.UpdatedAt
		}
		child := Span{ID: ch.RunID, Kind: "child", Name: ch.AgentName, RunID: ch.RunID, CallID: ch.CallID,
			StartMS: b.off(cv.Record.CreatedAt), EndMS: b.off(end), Status: cv.Record.Status, Children: cs,
			Detail: map[string]any{"usage": cv.Record.Usage}}
		attached := false
		for i := range t.spans {
			if (t.spans[i].Kind == "tool" || t.spans[i].Kind == "graph") && t.spans[i].CallID == ch.CallID {
				t.spans[i].Children = append(t.spans[i].Children, child)
				attached = true
				break
			}
		}
		if !attached {
			t.spans = append(t.spans, child)
		}
	}
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
