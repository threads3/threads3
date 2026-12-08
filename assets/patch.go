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
// Markdown level-2 heading for upsert_section, such as an ATX heading without its leading "## ".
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

type markdownInsertion struct {
	at     int
	length int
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

func markdownEmptyATXInsertion(line string) (pos int, insertion string, ok bool) {
	column := 0
	for pos < len(line) {
		if line[pos] == ' ' {
			column++
		} else if line[pos] == '\t' {
			column += 4 - column%4
		} else {
			break
		}
		pos++
	}
	if column > 3 || pos+1 >= len(line) || line[pos] != '#' || line[pos+1] != '#' {
		return 0, "", false
	}
	pos += 2
	if pos < len(line) && line[pos] == '#' {
		return 0, "", false
	}
	if pos == len(line) {
		return pos, " x", true
	}
	if line[pos] != ' ' && line[pos] != '\t' {
		return 0, "", false
	}
	rest := strings.Trim(line[pos:], " \t")
	for i := 0; i < len(rest); i++ {
		if rest[i] != '#' {
			return 0, "", false
		}
	}
	return pos + 1, "x", true
}

func prepareMarkdownHeadings(text string) (string, []markdownInsertion, map[int]bool) {
	var out strings.Builder
	out.Grow(len(text))
	var inserts []markdownInsertion
	emptyStarts := map[int]bool{}
	offset := 0
	for _, piece := range strings.SplitAfter(text, "\n") {
		line := strings.TrimSuffix(piece, "\n")
		line = strings.TrimSuffix(line, "\r")
		if pos, insertion, ok := markdownEmptyATXInsertion(line); ok {
			out.WriteString(piece[:pos])
			out.WriteString(insertion)
			out.WriteString(piece[pos:])
			inserts = append(inserts, markdownInsertion{at: offset + pos, length: len(insertion)})
			emptyStarts[offset] = true
		} else {
			out.WriteString(piece)
		}
		offset += len(piece)
	}
	return out.String(), inserts, emptyStarts
}

func markdownOriginalPosition(pos int, inserts []markdownInsertion) int {
	shift := 0
	for _, insert := range inserts {
		transformedAt := insert.at + shift
		if pos < transformedAt+insert.length {
			break
		}
		shift += insert.length
	}
	return pos - shift
}

func markdownH2Headings(text string) []markdownHeading {
	prepared, inserts, emptyStarts := prepareMarkdownHeadings(text)
	source := []byte(prepared)
	doc := goldmark.New().Parser().Parse(mdtext.NewReader(source))
	var headings []markdownHeading
	for node := doc.FirstChild(); node != nil; node = node.NextSibling() {
		heading, ok := node.(*ast.Heading)
		if !ok || heading.Level != 2 || heading.Lines().Len() == 0 {
			continue
		}
		segment := heading.Lines().At(0)
		start := markdownOriginalPosition(markdownLineStart(prepared, segment.Start), inserts)
		title := strings.TrimSpace(string(heading.Lines().Value(source)))
		if emptyStarts[start] {
			title = ""
		}
		headings = append(headings, markdownHeading{start: start, title: title})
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
