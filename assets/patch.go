package assets

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	mdtext "github.com/yuin/goldmark/text"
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

type markdownHeading struct {
	start int
	title string
}

func markdownLineStart(text string, pos int) int {
	if pos > len(text) {
		pos = len(text)
	}
	if i := strings.LastIndexByte(text[:pos], '\n'); i >= 0 {
		return i + 1
	}
	return 0
}

func markdownH2Headings(text string) []markdownHeading {
	source := []byte(text)
	doc := goldmark.New().Parser().Parse(mdtext.NewReader(source))
	var headings []markdownHeading
	for node := doc.FirstChild(); node != nil; node = node.NextSibling() {
		heading, ok := node.(*ast.Heading)
		if !ok || heading.Level != 2 || heading.Lines().Len() == 0 {
			continue
		}
		segment := heading.Lines().At(0)
		headings = append(headings, markdownHeading{
			start: markdownLineStart(text, segment.Start),
			title: strings.TrimSpace(string(heading.Lines().Value(source))),
		})
	}
	return headings
}

func upsertSection(text, section, body string) string {
	heading := "## " + section
	body = strings.TrimSpace(body)
	replacement := heading + "\n\n" + body + "\n"
	headings := markdownH2Headings(text)
	start := -1
	end := len(text)
	for i, candidate := range headings {
		if candidate.title != section {
			continue
		}
		start = candidate.start
		if i+1 < len(headings) {
			end = headings[i+1].start
		}
		break
	}
	if start < 0 {
		return appendText(text, replacement, false)
	}
	var out strings.Builder
	out.WriteString(text[:start])
	if start > 0 && !strings.HasSuffix(out.String(), "\n\n") {
		out.WriteByte('\n')
	}
	out.WriteString(replacement)
	if end < len(text) {
		out.WriteByte('\n')
		out.WriteString(text[end:])
	}
	return out.String()
}
