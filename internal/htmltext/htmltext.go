// Package htmltext is the shared deliberately-simple HTML → text
// converter used by the research tools and the coding agent's
// web_fetch.
package htmltext

import (
	"html"
	"regexp"
	"strings"
)

var (
	scriptRe = regexp.MustCompile(`(?is)<(script|style|noscript)[^>]*>.*?</(script|style|noscript)>`)
	blockRe  = regexp.MustCompile(`(?i)</?(p|div|br|li|h[1-6]|tr|section|article)[^>]*>`)
	tagRe    = regexp.MustCompile(`<[^>]+>`)
	titleRe  = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
	blankRe  = regexp.MustCompile(`\n\s*\n+`)
)

// Convert drops scripts/styles, turns block tags into newlines, strips
// tags, unescapes entities. Returns (title, text).
func Convert(src string) (title, text string) {
	if m := titleRe.FindStringSubmatch(src); m != nil {
		title = strings.TrimSpace(html.UnescapeString(m[1]))
	}
	s := scriptRe.ReplaceAllString(src, "")
	s = blockRe.ReplaceAllString(s, "\n")
	s = tagRe.ReplaceAllString(s, "")
	s = html.UnescapeString(s)
	var lines []string
	for _, l := range strings.Split(s, "\n") {
		lines = append(lines, strings.Join(strings.Fields(l), " "))
	}
	return title, strings.TrimSpace(blankRe.ReplaceAllString(strings.Join(lines, "\n"), "\n\n"))
}
