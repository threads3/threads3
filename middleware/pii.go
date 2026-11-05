package middleware

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// ——— PII (before_model + after_model, design 22 F7) ———

// PII masks personal data: in what the model sees (user text and tool
// results, request-only — the stored history keeps the originals for the
// owner) and in the model's reply (persisted masked). Compare LangChain's
// PIIMiddleware.
type PII struct {
	// Types are built-in detectors: email, phone (mainland mobile),
	// id_card (mainland resident ID), bank_card, ip. Empty = all.
	Types []string `json:"types,omitempty"`
	// Custom adds named RE2 patterns.
	Custom []PIIPattern `json:"custom,omitempty"`
	// Strategy: mask (default, "[EMAIL]"…), hash ("[EMAIL:1a2b3c4d]",
	// the same value always maps to the same token) or block (a new user
	// message with personal data ends the run with BlockMessage, a reply
	// with it is replaced by BlockMessage; tool results and older
	// messages are masked).
	Strategy string `json:"strategy,omitempty"`
	// BlockMessage is the answer of block (default 检测到个人信息…).
	BlockMessage string `json:"block_message,omitempty"`
	// Input / ToolResults / Reply choose where to apply (all false = all).
	Input       bool `json:"input,omitempty"`
	ToolResults bool `json:"tool_results,omitempty"`
	Reply       bool `json:"reply,omitempty"`
}

// PIIPattern is a custom detector.
type PIIPattern struct {
	Name    string `json:"name"`
	Pattern string `json:"pattern"`
}

var piiBuiltin = map[string]*regexp.Regexp{
	"email":     regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`),
	"id_card":   regexp.MustCompile(`\b[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx]\b`),
	"bank_card": regexp.MustCompile(`\b(?:62|4\d|5[1-5])\d{14,17}\b`),
	"phone":     regexp.MustCompile(`(?:^|[^\d])(1[3-9]\d{9})(?:[^\d]|$)`),
	"ip":        regexp.MustCompile(`\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b`),
}

// piiOrder applies longer formats first (an ID number is not a phone).
var piiOrder = []string{"email", "id_card", "bank_card", "phone", "ip"}

func (PII) Name() string { return "pii" }

type piiRule struct {
	label string
	re    *regexp.Regexp
	group bool // the match is capture group 1 (phone)
}

func (p PII) rules() []piiRule {
	want := map[string]bool{}
	for _, t := range p.Types {
		want[t] = true
	}
	var out []piiRule
	for _, name := range piiOrder {
		if len(p.Types) == 0 || want[name] {
			out = append(out, piiRule{label: name, re: piiBuiltin[name], group: name == "phone"})
		}
	}
	for _, c := range p.Custom {
		if re, err := regexp.Compile(c.Pattern); err == nil {
			out = append(out, piiRule{label: c.Name, re: re})
		}
	}
	return out
}

func (p PII) token(label, v string) string {
	tag := "[" + upper(label)
	if p.Strategy == "hash" {
		sum := sha256.Sum256([]byte(v))
		tag += ":" + hex.EncodeToString(sum[:4])
	}
	return tag + "]"
}

func upper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'a' && c <= 'z' {
			b[i] = c - 32
		}
	}
	return string(b)
}

// mask returns s with every detected value replaced and the count.
func (p PII) mask(s string) (string, int) {
	n := 0
	for _, r := range p.rules() {
		if r.group {
			s = r.re.ReplaceAllStringFunc(s, func(m string) string {
				sub := r.re.FindStringSubmatch(m)
				n++
				return replaceOnce(m, sub[1], p.token(r.label, sub[1]))
			})
			continue
		}
		s = r.re.ReplaceAllStringFunc(s, func(m string) string {
			n++
			return p.token(r.label, m)
		})
	}
	return s, n
}

func replaceOnce(s, old, repl string) string {
	for i := 0; i+len(old) <= len(s); i++ {
		if s[i:i+len(old)] == old {
			return s[:i] + repl + s[i+len(old):]
		}
	}
	return s
}

func (p PII) all() bool { return !p.Input && !p.ToolResults && !p.Reply }

func (p PII) blockMessage() string {
	if p.BlockMessage != "" {
		return p.BlockMessage
	}
	return "检测到消息里包含个人信息（如手机号、身份证号、邮箱），已拦截。请删除这些信息后再发送。"
}

// BeforeModel masks user text and tool results in the request only.
func (p PII) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	in, tr := p.Input || p.all(), p.ToolResults || p.all()
	if !in && !tr {
		return nil
	}
	msgs := c.Request.Messages
	if in && p.Strategy == "block" && len(msgs) > 0 {
		last := msgs[len(msgs)-1]
		if last.Role == schema.RoleUser {
			for _, b := range last.Content {
				if b.Type == schema.BlockText {
					if _, n := p.mask(b.Text); n > 0 {
						c.Finish(p.Name(), p.blockMessage())
						c.Note(p.Name(), fmt.Sprintf("blocked a message with %d personal data value(s)", n))
						return nil
					}
				}
			}
		}
	}
	var out []schema.Message
	total := 0
	for mi, m := range msgs {
		var blocks []schema.Block
		for bi, b := range m.Content {
			switch {
			case in && m.Role == schema.RoleUser && b.Type == schema.BlockText:
				if t, n := p.mask(b.Text); n > 0 {
					blocks = ensureCopy(blocks, m.Content)
					blocks[bi].Text, total = t, total+n
				}
			case tr && b.Type == schema.BlockToolResult:
				var cs []schema.Block
				for ci, cb := range b.Content {
					if cb.Type != schema.BlockText {
						continue
					}
					if t, n := p.mask(cb.Text); n > 0 {
						cs = ensureCopy(cs, b.Content)
						cs[ci].Text, total = t, total+n
					}
				}
				if cs != nil {
					blocks = ensureCopy(blocks, m.Content)
					blocks[bi].Content = cs
				}
			}
		}
		if blocks != nil {
			if out == nil {
				out = append([]schema.Message(nil), msgs...)
			}
			out[mi].Content = blocks
		}
	}
	if out != nil {
		c.Request.Messages = out
		c.Note(p.Name(), fmt.Sprintf("masked %d personal data value(s) in the request", total))
	}
	return nil
}

func ensureCopy(cur, src []schema.Block) []schema.Block {
	if cur != nil {
		return cur
	}
	return append([]schema.Block(nil), src...)
}

// AfterModel masks the reply before it is stored.
func (p PII) AfterModel(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
	if !p.Reply && !p.all() {
		return nil
	}
	total := 0
	for i, b := range msg.Content {
		if b.Type != schema.BlockText {
			continue
		}
		if t, n := p.mask(b.Text); n > 0 {
			msg.Content[i].Text, total = t, total+n
		}
	}
	if total > 0 && p.Strategy == "block" {
		kept := msg.Content[:0]
		for _, b := range msg.Content {
			if b.Type != schema.BlockText {
				kept = append(kept, b)
			}
		}
		msg.Content = append([]schema.Block{{Type: schema.BlockText, Text: p.blockMessage()}}, kept...)
		c.Note(p.Name(), fmt.Sprintf("blocked a reply with %d personal data value(s)", total))
		return nil
	}
	if total > 0 {
		c.Note(p.Name(), fmt.Sprintf("masked %d personal data value(s) in the reply", total))
	}
	return nil
}

// Requires: rewriting the reply needs edit_reply, blocking finish_run.
func (PII) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermEditReply, runtime.PermFinishRun}
}

// PIITypes are the built-in detector names.
var PIITypes = piiOrder
