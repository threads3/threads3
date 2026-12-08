package assets

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// Patch operation names for structured text asset updates.
const (
	PatchReplaceAll    = "replace_all"
	PatchAppend        = "append"
	PatchPrepend       = "prepend"
	PatchUpsertSection = "upsert_section"
)

// PatchOperation is one deterministic text modification. Section names a
// Markdown level-2 heading without the leading "## " for upsert_section.
type PatchOperation struct {
	Op      string `json:"op"`
	Find    string `json:"find,omitempty"`
	Text    string `json:"text,omitempty"`
	Section string `json:"section,omitempty"`
}

// Patch is a structured modification to a text asset. It deliberately does
// not carry free-form replacement bytes outside typed operations.
type Patch struct {
	Operations []PatchOperation `json:"operations"`
}

// Validate checks patch structure.
func (p Patch) Validate() error {
	if len(p.Operations) == 0 {
		return errors.New("assets: patch has no operations")
	}
	for i, op := range p.Operations {
		if !utf8.ValidString(op.Find) || !utf8.ValidString(op.Text) || !utf8.ValidString(op.Section) {
			return fmt.Errorf("assets: patch operation %d is not valid utf-8", i)
		}
		switch op.Op {
		case PatchReplaceAll:
			if op.Find == "" {
				return fmt.Errorf("assets: patch operation %d replace_all has empty find", i)
			}
		case PatchAppend, PatchPrepend:
			if strings.TrimSpace(op.Text) == "" {
				return fmt.Errorf("assets: patch operation %d %s has empty text", i, op.Op)
			}
		case PatchUpsertSection:
			if strings.TrimSpace(op.Section) == "" || strings.ContainsAny(op.Section, "\r\n") {
				return fmt.Errorf("assets: patch operation %d upsert_section has invalid section", i)
			}
			if strings.TrimSpace(op.Text) == "" {
				return fmt.Errorf("assets: patch operation %d upsert_section has empty text", i)
			}
		default:
			return fmt.Errorf("assets: patch operation %d has unknown op %q", i, op.Op)
		}
	}
	return nil
}

// Apply applies p to UTF-8 text data. Operations run in order.
func (p Patch) Apply(data []byte) ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if !utf8.Valid(data) {
		return nil, errors.New("assets: patch target is not valid utf-8")
	}
	text := string(data)
	for _, op := range p.Operations {
		switch op.Op {
		case PatchReplaceAll:
			if !strings.Contains(text, op.Find) {
				return nil, fmt.Errorf("assets: patch text %q not found", op.Find)
			}
			text = strings.ReplaceAll(text, op.Find, op.Text)
		case PatchAppend:
			text = appendText(text, op.Text, false)
		case PatchPrepend:
			text = appendText(op.Text, text, true)
		case PatchUpsertSection:
			text = upsertSection(text, op.Section, op.Text)
		}
	}
	return []byte(text), nil
}

func appendText(base, addition string, prepend bool) string {
	addition = strings.TrimSpace(addition)
	if prepend {
		if strings.TrimSpace(base) == "" {
			return addition + "\n"
		}
		return addition + "\n\n" + strings.TrimLeft(base, "\r\n")
	}
	if strings.TrimSpace(base) == "" {
		return addition + "\n"
	}
	return strings.TrimRight(base, "\r\n") + "\n\n" + addition + "\n"
}

type markdownScanner struct {
	open        bool
	char        byte
	length      int
	fenceBase   int
	listContent []int
}

func markdownIndent(line string) int {
	indent := 0
	for indent < len(line) && line[indent] == ' ' {
		indent++
	}
	return indent
}

func markdownThematicBreak(line string) bool {
	indent := markdownIndent(line)
	if indent > 3 {
		return false
	}
	line = strings.TrimRight(line[indent:], " \t")
	if line == "" || line[0] != '-' && line[0] != '_' && line[0] != '*' {
		return false
	}
	ch := line[0]
	count := 0
	for i := 0; i < len(line); i++ {
		if line[i] == ch {
			count++
			continue
		}
		if line[i] != ' ' && line[i] != '\t' {
			return false
		}
	}
	return count >= 3
}

func markdownListMarker(line string) (indent, content int, ok bool) {
	indent = markdownIndent(line)
	if indent > 3 || markdownThematicBreak(line) {
		return 0, 0, false
	}
	i := indent
	if i < len(line) && (line[i] == '-' || line[i] == '+' || line[i] == '*') {
		i++
	} else {
		digits := 0
		for i < len(line) && digits < 10 && line[i] >= '0' && line[i] <= '9' {
			i++
			digits++
		}
		if digits == 0 || digits > 9 || i >= len(line) || line[i] != '.' && line[i] != ')' {
			return 0, 0, false
		}
		i++
	}
	markerEnd := i
	spaces := 0
	for i < len(line) && line[i] == ' ' {
		i++
		spaces++
	}
	if spaces == 0 && i < len(line) && line[i] != '\t' {
		return 0, 0, false
	}
	if spaces > 4 {
		spaces = 1
	}
	if spaces == 0 {
		spaces = 1
	}
	return indent, markerEnd + spaces, true
}

func (s *markdownScanner) containerIndent(line string) int {
	text := strings.TrimRight(line, "\r\n")
	if strings.TrimSpace(text) == "" {
		if len(s.listContent) == 0 {
			return 0
		}
		return s.listContent[len(s.listContent)-1]
	}
	indent := markdownIndent(text)
	if markerIndent, content, ok := markdownListMarker(text); ok {
		for len(s.listContent) > 0 && s.listContent[len(s.listContent)-1] > markerIndent {
			s.listContent = s.listContent[:len(s.listContent)-1]
		}
		s.listContent = append(s.listContent, content)
		return content
	}
	for len(s.listContent) > 0 && indent < s.listContent[len(s.listContent)-1] {
		s.listContent = s.listContent[:len(s.listContent)-1]
	}
	if len(s.listContent) == 0 {
		return 0
	}
	return s.listContent[len(s.listContent)-1]
}

func (s *markdownScanner) boundary(line string) bool {
	line = strings.TrimRight(line, "\r\n")
	for {
		indent := markdownIndent(line)
		base := 0
		if s.open {
			if strings.TrimSpace(line) != "" && indent < s.fenceBase {
				s.open = false
				continue
			}
			base = s.fenceBase
		} else {
			base = s.containerIndent(line)
		}
		if indent < base || indent-base > 3 {
			return false
		}
		trimmed := line[indent:]
		if trimmed == "" || trimmed[0] != '`' && trimmed[0] != '~' {
			return false
		}
		ch := trimmed[0]
		n := 0
		for n < len(trimmed) && trimmed[n] == ch {
			n++
		}
		if n < 3 {
			return false
		}
		rest := trimmed[n:]
		if s.open {
			if ch == s.char && n >= s.length && strings.Trim(rest, " \t") == "" {
				s.open = false
				return true
			}
			return false
		}
		if ch == '`' && strings.Contains(rest, "`") {
			return false
		}
		s.open = true
		s.char = ch
		s.length = n
		s.fenceBase = base
		return true
	}
}

func upsertSection(text, section, body string) string {
	heading := "## " + section
	body = strings.TrimSpace(body)
	replacement := heading + "\n\n" + body + "\n"
	lines := strings.SplitAfter(text, "\n")
	start := -1
	end := len(lines)
	var fence markdownScanner
	for i, line := range lines {
		trimmed := strings.TrimRight(line, "\r\n")
		if fence.boundary(line) {
			continue
		}
		if fence.open {
			continue
		}
		if trimmed == heading {
			start = i
			end = len(lines)
			for j := i + 1; j < len(lines); j++ {
				if fence.boundary(lines[j]) {
					continue
				}
				if fence.open {
					continue
				}
				if strings.HasPrefix(strings.TrimRight(lines[j], "\r\n"), "## ") {
					end = j
					break
				}
			}
			break
		}
	}
	if start < 0 {
		return appendText(text, replacement, false)
	}
	var out strings.Builder
	for _, line := range lines[:start] {
		out.WriteString(line)
	}
	if start > 0 && !strings.HasSuffix(out.String(), "\n\n") {
		out.WriteByte('\n')
	}
	out.WriteString(replacement)
	if end < len(lines) {
		out.WriteByte('\n')
		for _, line := range lines[end:] {
			out.WriteString(line)
		}
	}
	return out.String()
}
