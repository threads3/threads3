package middleware

import (
	"context"
	"fmt"
	"regexp"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// ——— KeywordReply (before_agent) ———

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

func (KeywordReply) Name() string { return "keyword_reply" }

func (k KeywordReply) BeforeAgent(ctx context.Context, c *runtime.ModelCall) error {
	q, _ := lastUserText(c.Request.Messages)
	if q == "" {
		return nil
	}
	for _, r := range k.Rules {
		re, err := regexp.Compile(r.Pattern)
		if err != nil {
			continue
		}
		if re.MatchString(q) {
			c.Finish(k.Name(), r.Reply)
			return nil
		}
	}
	return nil
}

// ——— ReplyRedact (after_model) ———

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

func (ReplyRedact) Name() string { return "reply_redact" }

func (r ReplyRedact) AfterModel(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
	n := 0
	for _, rule := range r.Rules {
		re, err := regexp.Compile(rule.Pattern)
		if err != nil {
			continue
		}
		repl := rule.Replace
		if repl == "" {
			repl = "***"
		}
		for i, b := range msg.Content {
			if b.Type != schema.BlockText {
				continue
			}
			if out := re.ReplaceAllLiteralString(b.Text, repl); out != b.Text {
				msg.Content[i].Text = out
				n++
			}
		}
	}
	if n > 0 {
		c.Note(r.Name(), fmt.Sprintf("rewrote %d text block(s) of the reply", n))
	}
	return nil
}

// ——— RunNotify (after_agent) ———

// RunNotify reports every finished run to URL through Send (the host
// supplies signing and SSRF-guarded delivery). Failures are recorded on
// the run, never retried into it.
type RunNotify struct {
	URL  string
	Send func(ctx context.Context, url string, r runtime.AgentResult) error
}

func (RunNotify) Name() string { return "run_notify" }

func (n RunNotify) AfterAgent(ctx context.Context, r runtime.AgentResult) error {
	if n.Send == nil || n.URL == "" {
		return nil
	}
	return n.Send(ctx, n.URL, r)
}

// ——— ReplyCheck (after_model, jump back to the model) ———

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

func (ReplyCheck) Name() string { return "reply_check" }

func (r ReplyCheck) AfterModel(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
	var text string
	for _, b := range msg.Content {
		switch b.Type {
		case schema.BlockToolUse:
			return nil
		case schema.BlockText:
			text += b.Text
		}
	}
	for _, rule := range r.Rules {
		re, err := regexp.Compile(rule.Pattern)
		if err != nil {
			continue
		}
		if re.MatchString(text) == (rule.Must == "not_match") {
			fb := rule.Feedback
			if fb == "" {
				if rule.Must == "match" {
					fb = fmt.Sprintf("the reply must match %q.", rule.Pattern)
				} else {
					fb = fmt.Sprintf("the reply must not contain anything matching %q.", rule.Pattern)
				}
			}
			c.Retry(r.Name(), fb)
			return nil
		}
	}
	return nil
}
