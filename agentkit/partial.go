package agentkit

import (
	"context"
	"encoding/json"
	"iter"
	"strings"
)

// PartialOutput is one incremental structured output snapshot yielded by
// StreamOutput[T]. When Complete is true, Value is the final validated
// output from the completed run.
type PartialOutput[T any] struct {
	Value    T
	Complete bool
	Raw      string
}

// ParsePartialJSON best-effort repairs an incomplete JSON prefix (closing
// unclosed string quotes, dropping dangling trailing commas/colons/keys,
// and closing open braces/brackets) and unmarshals it into T. Useful for
// streaming structured UI cards before a model finishes generating JSON.
func ParsePartialJSON[T any](raw string) (T, bool) {
	var zero T
	s := extractJSONPrefix(raw)
	if s == "" {
		return zero, false
	}
	repaired := closePartialJSON(s)
	var out T
	if err := json.Unmarshal([]byte(repaired), &out); err != nil {
		return zero, false
	}
	return out, true
}

func extractJSONPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Strip markdown code fence prefix when present.
	if idx := strings.Index(s, "```"); idx >= 0 {
		rest := s[idx+3:]
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			rest = rest[nl+1:]
		}
		if end := strings.Index(rest, "```"); end >= 0 {
			rest = rest[:end]
		}
		s = strings.TrimSpace(rest)
	}
	start := strings.IndexAny(s, "{[")
	if start < 0 {
		return ""
	}
	return s[start:]
}

func closePartialJSON(s string) string {
	var stack []byte
	inStr := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inStr {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			stack = append(stack, '}')
		case '[':
			stack = append(stack, ']')
		case '}', ']':
			if len(stack) > 0 && stack[len(stack)-1] == c {
				stack = stack[:len(stack)-1]
			}
		}
	}
	var b strings.Builder
	b.WriteString(s)
	if inStr {
		if escaped {
			// Drop dangling trailing backslash inside an open string.
			trimmed := strings.TrimSuffix(b.String(), `\`)
			b.Reset()
			b.WriteString(trimmed)
		}
		b.WriteByte('"')
	}
	cur := strings.TrimRight(b.String(), " \t\r\n")
	// Remove dangling key/value separators or partial object key without value.
	for len(cur) > 0 {
		last := cur[len(cur)-1]
		if last == ',' {
			cur = strings.TrimRight(cur[:len(cur)-1], " \t\r\n")
			continue
		}
		if last == ':' {
			cur += "null"
			break
		}
		// Partial bare keyword like "tr" / "fal" / "nu" or dangling key inside an object:
		if len(stack) > 0 && stack[len(stack)-1] == '}' && last == '"' {
			// Check whether this closing quote finished an object key without ": value"
			// by looking for the preceding structural token.
			if isDanglingObjectKey(cur) {
				if idx := lastKeyStart(cur); idx >= 0 {
					cur = strings.TrimRight(cur[:idx], " \t\r\n,")
				}
			}
		}
		break
	}
	b.Reset()
	b.WriteString(cur)
	for i := len(stack) - 1; i >= 0; i-- {
		b.WriteByte(stack[i])
	}
	return b.String()
}

func isDanglingObjectKey(s string) bool {
	// Walk backwards past the string literal ending at len(s)-1.
	start := lastKeyStart(s)
	if start <= 0 {
		return false
	}
	prev := strings.TrimRight(s[:start], " \t\r\n")
	if len(prev) == 0 {
		return false
	}
	c := prev[len(prev)-1]
	return c == '{' || c == ','
}

func lastKeyStart(s string) int {
	if len(s) < 2 || s[len(s)-1] != '"' {
		return -1
	}
	for i := len(s) - 2; i >= 0; i-- {
		if s[i] == '"' {
			bs := 0
			for j := i - 1; j >= 0 && s[j] == '\\'; j-- {
				bs++
			}
			if bs%2 == 0 {
				return i
			}
		}
	}
	return -1
}

// StreamOutput streams incremental partial structured outputs of type T as
// the agent generates JSON (either via native ResponseFormat text deltas or
// the synthetic `respond` tool's EventToolCallDelta fragments), finishing
// with a Complete=true snapshot when valid JSON is reached.
func StreamOutput[T any](ctx context.Context, a *Agent, thread string, in Input, opts ...InvokeOption) iter.Seq2[PartialOutput[T], error] {
	return func(yield func(PartialOutput[T], error) bool) {
		var textBuf strings.Builder
		var toolBuf strings.Builder
		respondIndex := -1
		var lastRaw string

		emitPartial := func(raw string, complete bool) bool {
			val, ok := ParsePartialJSON[T](raw)
			if !ok {
				return true
			}
			encoded, _ := json.Marshal(val)
			if !complete && string(encoded) == lastRaw {
				return true // deduplicate identical intermediate states
			}
			lastRaw = string(encoded)
			return yield(PartialOutput[T]{Value: val, Complete: complete, Raw: raw}, nil)
		}

		for ev, err := range a.Stream(ctx, thread, in, opts...) {
			if err != nil {
				yield(PartialOutput[T]{}, err)
				return
			}
			switch ev.Kind {
			case EventToolCallDelta:
				if ev.ToolCall == nil {
					continue
				}
				if ev.ToolCall.Name == "respond" {
					respondIndex = ev.ToolCall.Index
				}
				if ev.ToolCall.Index == respondIndex || ev.ToolCall.Name == "respond" {
					toolBuf.WriteString(ev.Text)
					if !emitPartial(toolBuf.String(), false) {
						return
					}
				}
			case EventText:
				textBuf.WriteString(ev.Text)
				if respondIndex < 0 {
					if !emitPartial(textBuf.String(), false) {
						return
					}
				}
			case EventMessage:
				if ev.Message == nil {
					continue
				}
				for _, b := range ev.Message.Content {
					if b.Type == "tool_use" && b.ToolName == "respond" && len(b.Input) > 0 {
						if !emitPartial(string(b.Input), true) {
							return
						}
						return
					}
				}
			}
		}
		// Final native ResponseFormat / text JSON completion.
		if final := strings.TrimSpace(textBuf.String()); final != "" {
			emitPartial(final, true)
		}
	}
}
