package prebuilt

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/schema"
)

// ——— Moderation ———

// ContentRules are keyword and regex rules matched on normalized text
// (NormalizeText): keywords as substrings, regexes (RE2) anywhere.
type ContentRules struct {
	Keywords []string `json:"keywords,omitempty"`
	Regexes  []string `json:"regex,omitempty"`
}

// Rule limits (CompileContentRules refuses more).
const (
	MaxRuleKeywords   = 5000
	MaxRuleKeywordLen = 100
	MaxRuleRegexes    = 50
	MaxRuleRegexLen   = 200
)

// ContentMatcher is a compiled ContentRules (nil matches nothing).
type ContentMatcher struct {
	keywords []string // normalized, sorted: the first hit is deterministic
	regexes  []*regexp.Regexp
}

// ModerationHit is a matched rule. RuleID is safe to show to admins: the
// keyword, the pattern, or the classifier's label.
type ModerationHit struct {
	Direction string `json:"direction"` // input | output
	Kind      string `json:"kind"`      // keyword | regex | classifier
	RuleID    string `json:"rule_id"`
	Masked    bool   `json:"masked,omitempty"` // output: spans masked rather than the reply replaced
}

// CompileContentRules validates and compiles rules; the error names the
// offending rule. Empty rules compile to nil.
func CompileContentRules(r ContentRules) (*ContentMatcher, error) {
	if len(r.Keywords) > MaxRuleKeywords {
		return nil, i18n.Errorf("keywords: at most %d", MaxRuleKeywords)
	}
	if len(r.Regexes) > MaxRuleRegexes {
		return nil, i18n.Errorf("regex: at most %d", MaxRuleRegexes)
	}
	c := &ContentMatcher{}
	seen := map[string]bool{}
	for _, k := range r.Keywords {
		if utf8.RuneCountInString(k) > MaxRuleKeywordLen {
			return nil, i18n.Errorf("keyword %q is longer than %d characters", k, MaxRuleKeywordLen)
		}
		if n := NormalizeText(k); n != "" && !seen[n] {
			seen[n] = true
			c.keywords = append(c.keywords, n)
		}
	}
	slices.Sort(c.keywords)
	for _, p := range r.Regexes {
		if len(p) > MaxRuleRegexLen {
			return nil, i18n.Errorf("regex %q is longer than %d characters", p, MaxRuleRegexLen)
		}
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, i18n.Errorf("regex %q is invalid: %v", p, err)
		}
		c.regexes = append(c.regexes, re)
	}
	if len(c.keywords) == 0 && len(c.regexes) == 0 {
		return nil, nil
	}
	return c, nil
}

// MergeContentMatchers is the union of compiled matchers (each was
// checked against the limits on its own; nil ones are skipped, no rules
// at all = nil).
func MergeContentMatchers(ms ...*ContentMatcher) *ContentMatcher {
	out := &ContentMatcher{}
	for _, m := range ms {
		if m != nil {
			out.keywords = append(out.keywords, m.keywords...)
			out.regexes = append(out.regexes, m.regexes...)
		}
	}
	if len(out.keywords) == 0 && len(out.regexes) == 0 {
		return nil
	}
	slices.Sort(out.keywords)
	out.keywords = slices.Compact(out.keywords)
	return out
}

// NormalizeText is what rules match on: full-width forms half-width,
// zero-width characters stripped, case folded.
func NormalizeText(s string) string {
	n, _, _ := normalizeMap(s)
	return n
}

// normalizeMap is NormalizeText plus, per byte of the result, the byte
// range of the original rune it came from (to mask the original text).
func normalizeMap(s string) (string, []int, []int) {
	var b strings.Builder
	b.Grow(len(s))
	start := make([]int, 0, len(s))
	end := make([]int, 0, len(s))
	for i, r := range s {
		size := utf8.RuneLen(r)
		if r == utf8.RuneError {
			size = 1
		}
		before := b.Len()
		switch {
		case r >= 0xFF01 && r <= 0xFF5E: // full-width → half-width
			b.WriteRune(unicode.ToLower(r - 0xFEE0))
		case r == 0x3000: // ideographic space
			b.WriteRune(' ')
		case r == 0x200B, r == 0x200C, r == 0x200D, r == 0x200E, r == 0x200F, r == 0xFEFF, r == 0x2060: // zero-width
		default:
			b.WriteRune(unicode.ToLower(r))
		}
		for j := before; j < b.Len(); j++ {
			start = append(start, i)
			end = append(end, i+size)
		}
	}
	return b.String(), start, end
}

// Check reports the first rule text hits (keywords first), or nil.
func (c *ContentMatcher) Check(text string) *ModerationHit {
	if c == nil {
		return nil
	}
	norm := NormalizeText(text)
	for _, k := range c.keywords {
		if strings.Contains(norm, k) {
			return &ModerationHit{Kind: "keyword", RuleID: k}
		}
	}
	for _, re := range c.regexes {
		if re.MatchString(norm) {
			return &ModerationHit{Kind: "regex", RuleID: re.String()}
		}
	}
	return nil
}

// Mask returns text with every matched span replaced by *** (matched on
// the normalized text, mapped back so the rest keeps its characters;
// overlapping and adjacent spans merge) and the first hit (nil: none).
func (c *ContentMatcher) Mask(text string) (string, *ModerationHit) {
	hit := c.Check(text)
	if hit == nil {
		return text, nil
	}
	norm, ns, ne := normalizeMap(text)
	type span struct{ s, e int }
	var spans []span
	add := func(s, e int) {
		if e > s {
			spans = append(spans, span{ns[s], ne[e-1]})
		}
	}
	for _, k := range c.keywords {
		for from := 0; ; {
			i := strings.Index(norm[from:], k)
			if i < 0 {
				break
			}
			add(from+i, from+i+len(k))
			from += i + 1
		}
	}
	for _, re := range c.regexes {
		for _, m := range re.FindAllStringIndex(norm, -1) {
			add(m[0], m[1])
		}
	}
	slices.SortFunc(spans, func(a, b span) int { return a.s - b.s })
	var b strings.Builder
	cur := 0
	for i := 0; i < len(spans); i++ {
		s, e := spans[i].s, spans[i].e
		for i+1 < len(spans) && spans[i+1].s <= e {
			i++
			e = max(e, spans[i].e)
		}
		if s < cur {
			s = cur
		}
		b.WriteString(text[cur:s])
		b.WriteString("***")
		cur = max(cur, e)
	}
	b.WriteString(text[cur:])
	return b.String(), hit
}

// ModerationPolicy is the content policy one model call is under.
type ModerationPolicy struct {
	// Input rules check each new user input (the request's last message
	// when it is the user's own text); a hit answers with Reply and ends
	// the run — the model is not called.
	Input *ContentMatcher
	// Classify optionally judges a new user input that passed Input
	// (e.g. a model with structured output): flagged → as an Input hit
	// with the label as rule. Errors pass the input (fail-open); a call
	// gets ClassifyTimeout (default 10 s).
	Classify        func(ctx context.Context, text string) (flagged bool, label string, err error)
	ClassifyTimeout time.Duration
	// Output rules check the final reply (one without tool calls): a hit
	// replaces it with Reply, or masks the matched spans with Mask.
	Output *ContentMatcher
	Mask   bool
	// Reply answers a blocked input or replaces a blocked reply.
	Reply string
}

// ModerationConfig configures Moderation.
type ModerationConfig struct {
	// Policy is resolved per model call (rules may change at run time;
	// nil = no moderation for this call); rt is the call's Runtime (may
	// be nil).
	Policy func(ctx context.Context, rt *agentkit.Runtime) *ModerationPolicy
	// OnHit is told every hit (an audit log); it must not fail the call.
	OnHit func(ctx context.Context, rt *agentkit.Runtime, hit ModerationHit)
}

// DefaultModerationReply answers a blocked input when the policy sets no
// Reply.
const DefaultModerationReply = "Sorry, I can't help with that."

// Moderation applies content rules around every model call (wrap_model_call
// — agent turns and workflow model nodes alike, whatever channel started
// the run): new user input before the model sees it, the final reply
// before it is stored. Blocked replies are replaced in the stored history
// too. Under Restrict it needs finish_run (it answers instead of the
// model) and edit_reply.
func Moderation(cfg ModerationConfig) agentkit.Middleware {
	return agentkit.WrapModelCall("moderation", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		var p *ModerationPolicy
		if cfg.Policy != nil {
			p = cfg.Policy(ctx, r.Runtime)
		}
		if p == nil {
			return next(ctx, r)
		}
		reply := p.Reply
		if reply == "" {
			reply = i18n.T(DefaultModerationReply)
		}
		hit := func(h ModerationHit) {
			if cfg.OnHit != nil {
				cfg.OnHit(ctx, r.Runtime, h)
			}
		}
		if text, ok := newInput(r.Messages); ok {
			h := p.Input.Check(text)
			if h == nil && p.Classify != nil {
				h = classify(ctx, p, text)
			}
			if h != nil {
				h.Direction = "input"
				hit(*h)
				return finishWith(reply), nil
			}
		}
		resp, err := next(ctx, r)
		if err != nil || resp == nil || resp.Message == nil || p.Output == nil || hasToolUse(*resp.Message) {
			return resp, err
		}
		text := schema.Text(resp.Message.Content)
		h := p.Output.Check(text)
		if h == nil {
			return resp, nil
		}
		h.Direction, h.Masked = "output", p.Mask
		hit(*h)
		out := *resp
		if p.Mask {
			out.Message, _ = mapReplyText(resp.Message, func(s string) string { m, _ := p.Output.Mask(s); return m })
			return &out, nil
		}
		m := *resp.Message
		m.Content = []schema.Block{{Type: schema.BlockText, Text: reply}}
		out.Message = &m
		return &out, nil
	})
}

// newInput is the user's own text when the request's last message is a
// new user input (not tool results): checked once per input, not on every
// call of the tool loop that follows. Blocks a host injected (Source set:
// instructions, memories, knowledge passages, handoff notes) are not the
// user's words and are not checked.
func newInput(msgs []schema.Message) (string, bool) {
	if len(msgs) == 0 || !isUserInput(msgs[len(msgs)-1]) {
		return "", false
	}
	var b strings.Builder
	for _, bl := range msgs[len(msgs)-1].Content {
		if bl.Type == schema.BlockText && bl.Source == "" {
			b.WriteString(bl.Text)
			b.WriteByte('\n')
		}
	}
	t := strings.TrimSpace(b.String())
	return t, t != ""
}

func classify(ctx context.Context, p *ModerationPolicy, text string) *ModerationHit {
	d := p.ClassifyTimeout
	if d <= 0 {
		d = 10 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	flagged, label, err := p.Classify(cctx, text)
	if err != nil || !flagged {
		return nil // fail-open
	}
	return &ModerationHit{Kind: "classifier", RuleID: label}
}
