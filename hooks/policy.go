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
	"path"
	"regexp"
	"strconv"
	"unicode/utf8"
)

// Policy is an ordered rule set.
type Policy struct {
	Rules []Rule `json:"rules"`
}

// Rule is one declarative guard on tool calls.
type Rule struct {
	ID       string   `json:"id,omitempty"`
	Name     string   `json:"name,omitempty"`
	Disabled bool     `json:"disabled,omitempty"`
	Event    string   `json:"event"`             // "pre" | "post"
	Tools    []string `json:"tools,omitempty"`   // tool-name globs (path.Match)
	Effects  []string `json:"effects,omitempty"` // read_only|workspace_write|exec|external_write
	When     []Cond   `json:"when,omitempty"`    // ALL must hold
	Action   string   `json:"action"`            // pre: deny|ask ; post: redact|append|error|truncate
	Message  string   `json:"message,omitempty"` // deny/ask reason; append/error text; redact replacement (default "***")
	Pattern  string   `json:"pattern,omitempty"` // redact: RE2 regex
	Max      int      `json:"max,omitempty"`     // truncate: max runes
}

// Cond tests one field of the call.
type Cond struct {
	Field string `json:"field"` // "input.a.b.0" or "result" (post rules only)
	Op    string `json:"op"`    // eq ne contains not_contains regex not_regex gt gte lt lte exists not_exists
	Value string `json:"value,omitempty"`
}

var condFieldRe = regexp.MustCompile(`^input(\.[A-Za-z0-9_-]{1,64}){1,8}$`)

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
	if r.ID != "" {
		return r.ID
	}
	return fmt.Sprintf("rule %d", fallback+1)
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
func (c compiledCond) eval(input json.RawMessage, result string) (bool, error) {
	val, ok := fieldValue(c.Field, input, result)
	switch c.Op {
	case "exists":
		return ok, nil
	case "not_exists":
		return !ok, nil
	}
	if !ok {
		return false, nil // missing field: every other op is false
	}
	switch c.Op {
	case "eq":
		return val == c.Value, nil
	case "ne":
		return val != c.Value, nil
	case "contains":
		return bytes.Contains([]byte(val), []byte(c.Value)), nil
	case "not_contains":
		return !bytes.Contains([]byte(val), []byte(c.Value)), nil
	case "regex":
		return c.re != nil && c.re.MatchString(val), nil
	case "not_regex":
		return c.re == nil || !c.re.MatchString(val), nil
	case "gt", "gte", "lt", "lte":
		f, err1 := strconv.ParseFloat(val, 64)
		want, err2 := strconv.ParseFloat(c.Value, 64)
		if err1 != nil || err2 != nil {
			return false, nil
		}
		switch c.Op {
		case "gt":
			return f > want, nil
		case "gte":
			return f >= want, nil
		case "lt":
			return f < want, nil
		case "lte":
			return f <= want, nil
		}
	}
	return false, nil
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
}

// NewPolicyRunner validates+compiles a Policy; effectOf reports a tool's
// effect ("" when unknown) and may be nil.
func NewPolicyRunner(p Policy, effectOf func(tool string) string) (*PolicyRunner, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	pr := &PolicyRunner{effectOf: effectOf}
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
		decision := Decision(0)
		switch r.Action {
		case "deny":
			decision = DecDeny
		case "ask":
			decision = DecAsk
		}
		msg := out1024(r.Message)
		if msg == "" {
			if decision == DecDeny {
				msg = "blocked by policy"
			} else {
				msg = "approval required by policy"
			}
		}
		tr := Trace{Event: EventPreToolUse, Matcher: r.matcher(i), Output: msg}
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
		ok, _ := c.eval(input, result)
		if !ok {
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
	if changed && !utf8.ValidString(text) {
		// ReplaceAllLiteralString on invalid UTF-8 yields garbage — keep the
		// original rather than corrupt it.
		changed = false
	} else if changed {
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
		return action == "deny" || action == "ask"
	case "post":
		return action == "redact" || action == "append" || action == "error" || action == "truncate"
	}
	return false
}

// Validate checks the rule set; the error names the offending rule/field
// in user-facing Chinese.
func (p Policy) Validate() error {
	if len(p.Rules) > 32 {
		return fmt.Errorf("规则过多：最多 32 条（当前 %d）", len(p.Rules))
	}
	var okOps = map[string]bool{
		"eq": true, "ne": true, "contains": true, "not_contains": true,
		"regex": true, "not_regex": true, "gt": true, "gte": true, "lt": true,
		"lte": true, "exists": true, "not_exists": true,
	}
	for i, r := range p.Rules {
		at := fmt.Sprintf("第 %d 条规则", i+1)
		if r.Event != "pre" && r.Event != "post" {
			return fmt.Errorf("%s：event 必须是 \"pre\" 或 \"post\"（当前 %q）", at, r.Event)
		}
		if !validEventAction(r.Event, r.Action) {
			return fmt.Errorf("%s：event=%q 时 action 不合法（%q）", at, r.Event, r.Action)
		}
		if len(r.Tools) > 16 {
			return fmt.Errorf("%s：tools 最多 16 项", at)
		}
		for _, g := range r.Tools {
			if len(g) > 128 {
				return fmt.Errorf("%s：tools 里的通配超过 128 字符", at)
			}
			if _, err := path.Match(g, ""); err != nil {
				return fmt.Errorf("%s：tools 通配 %q 不合法：%w", at, g, err)
			}
		}
		for _, ef := range r.Effects {
			if !validEffects[ef] {
				return fmt.Errorf("%s：effects 含未知值 %q（允许 read_only|workspace_write|exec|external_write）", at, ef)
			}
		}
		if len(r.When) > 8 {
			return fmt.Errorf("%s：when 最多 8 条条件", at)
		}
		for _, c := range r.When {
			if c.Field == "result" {
				if r.Event != "post" {
					return fmt.Errorf("%s：result 条件只能用于 post 规则", at)
				}
			} else if !condFieldRe.MatchString(c.Field) {
				return fmt.Errorf("%s：条件字段 %q 必须是 input.x.y 或 result", at, c.Field)
			}
			if !okOps[c.Op] {
				return fmt.Errorf("%s：条件运算符 %q 不合法", at, c.Op)
			}
			switch c.Op {
			case "regex", "not_regex":
				if len(c.Value) > 500 {
					return fmt.Errorf("%s：条件正则超过 500 字符", at)
				}
				if _, err := regexp.Compile(c.Value); err != nil {
					return fmt.Errorf("%s：条件正则无法编译：%w", at, err)
				}
			case "gt", "gte", "lt", "lte":
				if _, err := strconv.ParseFloat(c.Value, 64); err != nil {
					return fmt.Errorf("%s：%s 的值 %q 不是数字", at, c.Op, c.Value)
				}
			}
		}
		if len(r.Message) > 1024 {
			return fmt.Errorf("%s：message 超过 1024 字符", at)
		}
		switch r.Action {
		case "redact":
			if r.Pattern == "" {
				return fmt.Errorf("%s：redact 需要 pattern", at)
			}
			if len(r.Pattern) > 500 {
				return fmt.Errorf("%s：redact pattern 超过 500 字符", at)
			}
			if _, err := regexp.Compile(r.Pattern); err != nil {
				return fmt.Errorf("%s：redact pattern 无法编译：%w", at, err)
			}
		case "truncate":
			if r.Max < 1 || r.Max > 100000 {
				return fmt.Errorf("%s：truncate 的 max 需在 [1,100000]（当前 %d）", at, r.Max)
			}
		case "append":
			if r.Message == "" {
				return fmt.Errorf("%s：append 需要 message", at)
			}
		}
	}
	return nil
}

// ParsePolicy decodes a strict JSON policy and validates it.
func ParsePolicy(raw []byte) (Policy, error) {
	var p Policy
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Policy{}, fmt.Errorf("hook 策略 JSON 解析失败：%w", err)
	}
	if err := p.Validate(); err != nil {
		return Policy{}, err
	}
	return p, nil
}
