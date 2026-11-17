// Declarative per-agent hook policy: rules evaluated in-process (never a
// shell) that can only tighten (deny/ask on PreToolUse) or rewrite tool
// results (redact/append/error/truncate on PostToolUse). Hosts parse a
// Policy out of agent.Definition.Extensions and wrap it with
// NewPolicyRunner; the runtime merges it with the engine-wide runner.
package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/threads3/framework/i18n"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// DefinitionExtension is the agent.Definition Extensions key carrying a
// definition's declarative hook Policy (hosts resolve it into the engine's
// DefinitionHooks; tools such as the run trace read it).
const DefinitionExtension = "threads3.hooks"

// Policy is an ordered rule set.
type Policy struct {
	Rules []Rule `json:"rules"`
}

// Rule is one declarative guard on tool calls.
type Rule struct {
	ID        string   `json:"id,omitempty"`
	Name      string   `json:"name,omitempty"`
	Disabled  bool     `json:"disabled,omitempty"`
	Event     string   `json:"event"`                // "pre" | "post"
	Tools     []string `json:"tools,omitempty"`      // tool-name globs (path.Match)
	Effects   []string `json:"effects,omitempty"`    // read_only|workspace_write|exec|external_write
	When      []Cond   `json:"when,omitempty"`       // ALL must hold
	Action    string   `json:"action"`               // pre: deny|ask ; post: redact|append|error|truncate
	Message   string   `json:"message,omitempty"`    // deny/ask reason; append/error text; redact replacement (default "***")
	Pattern   string   `json:"pattern,omitempty"`    // redact: RE2 regex
	Max       int      `json:"max,omitempty"`        // truncate: max runes
	URL       string   `json:"url,omitempty"`        // webhook: http(s) endpoint
	TimeoutMS int      `json:"timeout_ms,omitempty"` // webhook: ms, default 5000 (500..10000)
	OnError   string   `json:"on_error,omitempty"`   // webhook: pre allow|ask|deny (default deny); post ignore|block (default block)
}

// Cond tests one field of the call.
type Cond struct {
	Field string `json:"field"` // "input.a.b.0" or "result" (post rules only)
	Op    string `json:"op"`    // eq ne contains not_contains regex not_regex gt gte lt lte exists not_exists
	Value string `json:"value,omitempty"`
}

var condFieldRe = regexp.MustCompile(`^input(\.[A-Za-z0-9_-]{1,64}){1,8}$`)

// WebhookPayload is the JSON body a webhook rule POSTs to its URL.
type WebhookPayload struct {
	Event      string          `json:"event"` // "pre" | "post"
	Agent      string          `json:"agent,omitempty"`
	Tool       string          `json:"tool"`
	Effect     string          `json:"effect,omitempty"`
	Input      json.RawMessage `json:"input"`
	RunID      string          `json:"run_id"`
	TaskID     string          `json:"task_id"`
	Result     *string         `json:"result,omitempty"`   // post only: current working text
	IsError    bool            `json:"is_error,omitempty"` // post only
	Simulation bool            `json:"simulation,omitempty"`
	Rule       string          `json:"rule"`
}

// WebhookFunc performs the HTTP call; it returns the 2xx response body —
// every failure (network, timeout, non-2xx, oversize) is one error.
type WebhookFunc func(ctx context.Context, url string, timeout time.Duration, p WebhookPayload) ([]byte, error)

// Option tunes a PolicyRunner.
type Option func(*PolicyRunner)

// WithWebhook installs the callout used by action:"webhook" rules; a nil
// func makes webhook rules fail per their on_error (fail closed).
func WithWebhook(fn WebhookFunc) Option {
	return func(pr *PolicyRunner) { pr.webhook = fn }
}

// selector reports whether the rule applies to a tool.
func (r *Rule) selector(toolName, effect string) bool {
	if len(r.Tools) == 0 && len(r.Effects) == 0 {
		return true
	}
	for _, g := range r.Tools {
		if ok, err := path.Match(g, toolName); err == nil && ok {
			return true
		}
	}
	for _, ef := range r.Effects {
		if ef == effect {
			return true
		}
	}
	return false
}

func (r *Rule) matcher(fallback int) string {
	if r.Name != "" {
		return r.Name
	}
	if r.ID != "" && !strings.HasPrefix(r.ID, "r_") {
		return r.ID
	}
	return i18n.Sprintf("rule %d", fallback+1)
}

// fieldValue resolves a Cond field into a comparable string + exists flag.
// Numbers keep their JSON text; objects/arrays become compact JSON.
func fieldValue(field string, input json.RawMessage, result string) (string, bool) {
	if field == "result" {
		return result, true
	}
	var cur any
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.UseNumber()
	if err := dec.Decode(&cur); err != nil {
		return "", false
	}
	for _, seg := range splitDots(field[len("input."):]) {
		switch v := cur.(type) {
		case map[string]any:
			cur = v[seg]
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(v) {
				return "", false
			}
			cur = v[i]
		default:
			return "", false
		}
	}
	switch v := cur.(type) {
	case nil:
		return "", false
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case json.Number:
		return v.String(), true
	default: // object / array → compact JSON
		b, err := json.Marshal(v)
		if err != nil {
			return "", false
		}
		return string(b), true
	}
}

func splitDots(s string) []string {
	var out []string
	for i, j := 0, 0; j <= len(s); j++ {
		if j == len(s) || s[j] == '.' {
			out = append(out, s[i:j])
			i = j + 1
		}
	}
	return out
}

type compiledCond struct {
	Cond
	re *regexp.Regexp
}

// eval reports whether the condition holds on (input, result).
func (c compiledCond) eval(input json.RawMessage, result string) bool {
	val, ok := fieldValue(c.Field, input, result)
	switch c.Op {
	case "exists":
		return ok
	case "not_exists":
		return !ok
	}
	if !ok {
		return false // missing field: every other op is false
	}
	switch c.Op {
	case "eq":
		return val == c.Value
	case "ne":
		return val != c.Value
	case "contains":
		return bytes.Contains([]byte(val), []byte(c.Value))
	case "not_contains":
		return !bytes.Contains([]byte(val), []byte(c.Value))
	case "regex":
		return c.re != nil && c.re.MatchString(val)
	case "not_regex":
		return c.re == nil || !c.re.MatchString(val)
	case "gt", "gte", "lt", "lte":
		f, err1 := strconv.ParseFloat(val, 64)
		want, err2 := strconv.ParseFloat(c.Value, 64)
		if err1 != nil || err2 != nil {
			return false
		}
		switch c.Op {
		case "gt":
			return f > want
		case "gte":
			return f >= want
		case "lt":
			return f < want
		case "lte":
			return f <= want
		}
	}
	return false
}

type compiledRule struct {
	Rule
	conds []compiledCond
	re    *regexp.Regexp // redact pattern
}

// PolicyRunner evaluates a Policy in-process — it never shells out.
type PolicyRunner struct {
	rules    []compiledRule
	effectOf func(string) string
	webhook  WebhookFunc
}

// NewPolicyRunner validates+compiles a Policy; effectOf reports a tool's
// effect ("" when unknown) and may be nil.
func NewPolicyRunner(p Policy, effectOf func(tool string) string, opts ...Option) (*PolicyRunner, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	pr := &PolicyRunner{effectOf: effectOf}
	for _, o := range opts {
		o(pr)
	}
	for _, r := range p.Rules {
		cr := compiledRule{Rule: r}
		for _, c := range r.When {
			cc := compiledCond{Cond: c}
			if c.Op == "regex" || c.Op == "not_regex" {
				re, err := regexp.Compile(c.Value)
				if err != nil {
					return nil, fmt.Errorf("policy %q: bad condition regex: %w", cr.matcher(0), err)
				}
				cc.re = re
			}
			cr.conds = append(cr.conds, cc)
		}
		if r.Action == "redact" {
			re, err := regexp.Compile(r.Pattern)
			if err != nil {
				return nil, fmt.Errorf("policy %q: bad redact pattern: %w", cr.matcher(0), err)
			}
			cr.re = re
		}
		pr.rules = append(pr.rules, cr)
	}
	return pr, nil
}

// Pre implements runtime.HookRunner: strictest matching rule wins.
func (pr *PolicyRunner) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) PreOutcome {
	var out PreOutcome
	for i := range pr.rules {
		r := &pr.rules[i]
		if r.Disabled || r.Event != "pre" || !r.selector(toolName, pr.effect(toolName)) {
			continue
		}
		if !r.allConds(input, "") {
			continue
		}
		if r.Action == "webhook" && out.Decision == DecDeny {
			continue // already denied: don't call further webhooks
		}
		var decision Decision
		msg := out1024(r.Message)
		trOut := ""
		switch r.Action {
		case "deny":
			decision = DecDeny
		case "ask":
			decision = DecAsk
		case "webhook":
			decision, msg, trOut = pr.preWebhook(ctx, r, i, toolName, input, runID, taskID)
		}
		if msg == "" {
			switch decision {
			case DecDeny:
				msg = "blocked by policy"
			case DecAsk:
				msg = "approval required by policy"
			}
		}
		if trOut == "" {
			trOut = msg
		}
		tr := Trace{Event: EventPreToolUse, Matcher: r.matcher(i), Output: trOut}
		switch decision {
		case DecDeny:
			tr.Decision = "deny"
		case DecAsk:
			tr.Decision = "ask"
		}
		out.Traces = append(out.Traces, tr)
		if decision > out.Decision {
			out.Decision = decision
			out.Reason = msg
		}
	}
	return out
}

func (pr *PolicyRunner) effect(toolName string) string {
	if pr.effectOf == nil {
		return ""
	}
	return pr.effectOf(toolName)
}

func (r *compiledRule) allConds(input json.RawMessage, result string) bool {
	for _, c := range r.conds {
		if !c.eval(input, result) {
			return false
		}
	}
	return true
}

const truncSuffix = "…[truncated by policy]"

// Post implements runtime.HookRunner: matching rules rewrite the working
// text in order; `result` conditions see the text before that rule ran.
func (pr *PolicyRunner) Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) PostOutcome {
	var out PostOutcome
	text := resText
	changed := false
	for i := range pr.rules {
		r := &pr.rules[i]
		if r.Disabled || r.Event != "post" || !r.selector(toolName, pr.effect(toolName)) {
			continue
		}
		if !r.allConds(input, text) {
			continue
		}
		tr := Trace{Event: EventPostToolUse, Matcher: r.matcher(i)}
		switch r.Action {
		case "redact":
			repl := r.Message
			if repl == "" {
				repl = "***"
			}
			next := r.re.ReplaceAllLiteralString(text, repl)
			if next == text {
				continue
			}
			text, changed = next, true
			tr.Output = fmt.Sprintf("redacted (pattern %q)", r.Pattern)
		case "truncate":
			runes := []rune(text)
			if len(runes) <= r.Max {
				continue
			}
			text, changed = string(runes[:r.Max])+truncSuffix, true
			tr.Output = fmt.Sprintf("truncated to %d runes", r.Max)
		case "append":
			out.Append += "[hook] " + r.Message
			tr.Output = r.Message
		case "webhook":
			next, app, isErr2, trOut := pr.postWebhook(ctx, r, i, toolName, input, runID, taskID, text, isErr)
			if next != nil && *next != text {
				text, changed = *next, true
			}
			out.Append += app
			out.IsError = out.IsError || isErr2
			tr.Output = trOut
		case "error":
			msg := r.Message
			if msg == "" {
				msg = "result rejected by policy"
			}
			out.IsError = true
			out.Append += "[hook] " + msg
			tr.Output = msg
		}
		out.Traces = append(out.Traces, tr)
	}
	// ReplaceAllLiteralString on invalid UTF-8 yields garbage — keep the
	// original rather than corrupt it.
	if changed && utf8.ValidString(text) {
		out.Text = &text
	}
	return out
}

// ——— validation ———

var validEffects = map[string]bool{
	"read_only": true, "workspace_write": true, "exec": true, "external_write": true,
}

func validEventAction(event, action string) bool {
	switch event {
	case "pre":
		return action == "deny" || action == "ask" || action == "webhook"
	case "post":
		return action == "redact" || action == "append" || action == "error" || action == "truncate" || action == "webhook"
	}
	return false
}

// Validate checks the rule set; the error names the offending rule/field
// (localizable: package i18n).
func (p Policy) Validate() error {
	if len(p.Rules) > 32 {
		return i18n.Errorf("too many rules: at most 32 (got %d)", len(p.Rules))
	}
	var okOps = map[string]bool{
		"eq": true, "ne": true, "contains": true, "not_contains": true,
		"regex": true, "not_regex": true, "gt": true, "gte": true, "lt": true,
		"lte": true, "exists": true, "not_exists": true,
	}
	webhooks := 0
	for i, r := range p.Rules {
		at := i18n.Sprintf("rule #%d", i+1)
		if err := validateWebhook(r, at); err != nil {
			return err
		}
		if r.Action == "webhook" {
			if webhooks++; webhooks > maxWebhookRules {
				return i18n.Errorf("too many webhook rules: at most %d", maxWebhookRules)
			}
		}
		if r.Event != "pre" && r.Event != "post" {
			return i18n.Errorf("%s: event must be \"pre\" or \"post\" (got %q)", at, r.Event)
		}
		if !validEventAction(r.Event, r.Action) {
			return i18n.Errorf("%s: with event=%q the action is invalid (%q)", at, r.Event, r.Action)
		}
		if len(r.Tools) > 16 {
			return i18n.Errorf("%s: tools takes at most 16 entries", at)
		}
		for _, g := range r.Tools {
			if len(g) > 128 {
				return i18n.Errorf("%s: a tools glob is longer than 128 characters", at)
			}
			if _, err := path.Match(g, ""); err != nil {
				return i18n.Errorf("%s: tools glob %q is invalid: %w", at, g, err)
			}
		}
		for _, ef := range r.Effects {
			if !validEffects[ef] {
				return i18n.Errorf("%s: effects has an unknown value %q (allowed: read_only|workspace_write|exec|external_write)", at, ef)
			}
		}
		if len(r.When) > 8 {
			return i18n.Errorf("%s: when takes at most 8 conditions", at)
		}
		for _, c := range r.When {
			if c.Field == "result" {
				if r.Event != "post" {
					return i18n.Errorf("%s: result conditions only apply to post rules", at)
				}
			} else if !condFieldRe.MatchString(c.Field) {
				return i18n.Errorf("%s: condition field %q must be input.x.y or result", at, c.Field)
			}
			if !okOps[c.Op] {
				return i18n.Errorf("%s: condition operator %q is invalid", at, c.Op)
			}
			switch c.Op {
			case "regex", "not_regex":
				if len(c.Value) > 500 {
					return i18n.Errorf("%s: the condition regex is longer than 500 characters", at)
				}
				if _, err := regexp.Compile(c.Value); err != nil {
					return i18n.Errorf("%s: the condition regex does not compile: %w", at, err)
				}
			case "gt", "gte", "lt", "lte":
				if _, err := strconv.ParseFloat(c.Value, 64); err != nil {
					return i18n.Errorf("%s: the value of %s (%q) is not a number", at, c.Op, c.Value)
				}
			}
		}
		if len(r.Message) > 1024 {
			return i18n.Errorf("%s: message is longer than 1024 characters", at)
		}
		switch r.Action {
		case "redact":
			if r.Pattern == "" {
				return i18n.Errorf("%s: redact needs a pattern", at)
			}
			if len(r.Pattern) > 500 {
				return i18n.Errorf("%s: the redact pattern is longer than 500 characters", at)
			}
			if _, err := regexp.Compile(r.Pattern); err != nil {
				return i18n.Errorf("%s: the redact pattern does not compile: %w", at, err)
			}
		case "truncate":
			if r.Max < 1 || r.Max > 100000 {
				return i18n.Errorf("%s: truncate max must be in [1,100000] (got %d)", at, r.Max)
			}
		case "append":
			if r.Message == "" {
				return i18n.Errorf("%s: append needs a message", at)
			}
		}
	}
	return nil
}

const (
	maxWebhookRules   = 4
	defaultWebhookTTL = 5000
	maxWebhookText    = 256 << 10
	blockedByWebhook  = "[hook] result blocked: the external review service is unavailable"
)

func validateWebhook(r Rule, at string) error {
	if r.Action != "webhook" {
		if r.URL != "" || r.TimeoutMS != 0 || r.OnError != "" {
			return i18n.Errorf("%s: url / timeout_ms / on_error only apply to webhook rules", at)
		}
		return nil
	}
	if r.URL == "" {
		return i18n.Errorf("%s: the webhook URL is required", at)
	}
	if len(r.URL) > 2048 {
		return i18n.Errorf("%s: the webhook URL is longer than 2048 characters", at)
	}
	u, err := url.Parse(r.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return i18n.Errorf("%s: the webhook URL must be a full http(s):// URL", at)
	}
	if u.User != nil {
		return i18n.Errorf("%s: the webhook URL must not contain a user name or password", at)
	}
	if r.TimeoutMS != 0 && (r.TimeoutMS < 500 || r.TimeoutMS > 10000) {
		return i18n.Errorf("%s: the timeout must be between 500 and 10000 ms (got %d)", at, r.TimeoutMS)
	}
	ok := r.OnError == ""
	switch r.Event {
	case "pre":
		ok = ok || r.OnError == "allow" || r.OnError == "ask" || r.OnError == "deny"
	case "post":
		ok = ok || r.OnError == "ignore" || r.OnError == "block"
	}
	if !ok {
		return i18n.Errorf("%s: on_error %q is invalid (pre: allow|ask|deny, post: ignore|block)", at, r.OnError)
	}
	return nil
}

func (r *compiledRule) webhookTimeout() time.Duration {
	if r.TimeoutMS == 0 {
		return defaultWebhookTTL * time.Millisecond
	}
	return time.Duration(r.TimeoutMS) * time.Millisecond
}

func (pr *PolicyRunner) callWebhook(ctx context.Context, r *compiledRule, p WebhookPayload) ([]byte, error) {
	if pr.webhook == nil {
		return nil, i18n.Errorf("webhook not configured")
	}
	t := r.webhookTimeout()
	cctx, cancel := context.WithTimeout(ctx, t)
	defer cancel()
	return pr.webhook(cctx, r.URL, t, p)
}

func errText(err error) string {
	s := err.Error()
	if r := []rune(s); len(r) > 200 {
		s = string(r[:200]) + "…"
	}
	return s
}

// preWebhook returns the decision, the reason the model sees and the
// trace text.
func (pr *PolicyRunner) preWebhook(ctx context.Context, r *compiledRule, i int, toolName string, input json.RawMessage, runID, taskID string) (Decision, string, string) {
	body, err := pr.callWebhook(ctx, r, WebhookPayload{
		Event: "pre", Tool: toolName, Effect: pr.effect(toolName), Input: input,
		RunID: runID, TaskID: taskID, Rule: r.matcher(i),
	})
	var resp struct {
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
	}
	if err == nil {
		if jerr := json.Unmarshal(body, &resp); jerr != nil {
			err = i18n.Errorf("the response is not valid JSON")
		} else if resp.Decision != "allow" && resp.Decision != "ask" && resp.Decision != "deny" {
			err = i18n.Errorf("unknown decision %q", out1024(resp.Decision))
		}
	}
	if err != nil {
		onErr := r.OnError
		if onErr == "" {
			onErr = "deny"
		}
		d := map[string]Decision{"allow": DecNone, "ask": DecAsk, "deny": DecDeny}[onErr]
		reason := ""
		if d != DecNone {
			reason = i18n.Sprintf("the external review service is unavailable: %s", errText(err))
		}
		return d, reason, i18n.Sprintf("webhook failed (%s) → %s", errText(err), onErr)
	}
	reason := out1024(resp.Reason)
	d := map[string]Decision{"allow": DecNone, "ask": DecAsk, "deny": DecDeny}[resp.Decision]
	tr := "webhook → " + resp.Decision
	if reason != "" {
		tr += ": " + reason
	}
	return d, reason, tr
}

// postWebhook returns the replacement text (nil = unchanged), text to
// append, whether to flag the result as an error, and the trace text.
func (pr *PolicyRunner) postWebhook(ctx context.Context, r *compiledRule, i int, toolName string, input json.RawMessage, runID, taskID, text string, isErr bool) (*string, string, bool, string) {
	cur := text
	body, err := pr.callWebhook(ctx, r, WebhookPayload{
		Event: "post", Tool: toolName, Effect: pr.effect(toolName), Input: input,
		RunID: runID, TaskID: taskID, Result: &cur, IsError: isErr, Rule: r.matcher(i),
	})
	var resp struct {
		Text   *string `json:"text"`
		Append string  `json:"append"`
		Error  bool    `json:"error"`
	}
	if err == nil {
		switch {
		case json.Unmarshal(body, &resp) != nil:
			err = i18n.Errorf("the response is not valid JSON")
		case resp.Text != nil && len(*resp.Text) > maxWebhookText:
			err = i18n.Errorf("the returned text is larger than 256 KiB")
		case resp.Text != nil && !utf8.ValidString(*resp.Text):
			err = i18n.Errorf("the returned text is not valid UTF-8")
		case len(resp.Append) > 1024:
			err = i18n.Errorf("the returned append is longer than 1024 characters")
		}
	}
	if err != nil {
		if r.OnError == "ignore" {
			return nil, "", false, i18n.Sprintf("webhook failed (%s) → ignore", errText(err))
		}
		blocked := i18n.T(blockedByWebhook)
		return &blocked, "", true, i18n.Sprintf("webhook failed (%s) → block", errText(err))
	}
	var parts []string
	app := ""
	if resp.Text != nil && *resp.Text != text {
		parts = append(parts, i18n.T("rewrote the result"))
	}
	if resp.Append != "" {
		app = "[hook] " + resp.Append
		parts = append(parts, i18n.T("appended a note"))
	}
	if resp.Error {
		parts = append(parts, i18n.T("marked as an error"))
	}
	tr := i18n.T("webhook → no change")
	if len(parts) > 0 {
		tr = "webhook → " + strings.Join(parts, i18n.T(", "))
	}
	return resp.Text, app, resp.Error, tr
}

// ParsePolicy decodes a strict JSON policy and validates it.
func ParsePolicy(raw []byte) (Policy, error) {
	var p Policy
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Policy{}, i18n.Errorf("hook policy JSON: %w", err)
	}
	if err := p.Validate(); err != nil {
		return Policy{}, err
	}
	return p, nil
}
