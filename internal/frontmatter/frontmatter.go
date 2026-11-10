// Package frontmatter splits the "---" header off Markdown files
// (SKILL.md, slash commands).
package frontmatter

import "strings"

// Split returns the text between the first two "---" lines and the body
// after them; fm is "" (and body the whole text) without a header.
func Split(text string) (fm, body string) {
	rest, ok := strings.CutPrefix(text, "---")
	if !ok {
		return "", text
	}
	if r, ok := strings.CutPrefix(rest, "\r\n"); ok {
		rest = r
	} else if r, ok := strings.CutPrefix(rest, "\n"); ok {
		rest = r
	} else {
		return "", text
	}
	idx := strings.Index(rest, "\n---")
	if idx < 0 {
		return "", text
	}
	after := strings.TrimPrefix(rest[idx+4:], "\r")
	after = strings.TrimPrefix(after, "\n")
	return rest[:idx], after
}

// Field returns the value of a "key: value" line of fm.
func Field(fm, key string) string {
	for _, line := range strings.Split(fm, "\n") {
		if v, ok := strings.CutPrefix(line, key+":"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
