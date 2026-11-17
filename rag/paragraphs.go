package rag

import (
	"regexp"
	"strings"
)

// ChunkParagraphs is a second chunking strategy beside Splitter (the
// platform's knowledge bases use it): paragraphs packed up to size runes,
// a long paragraph cut near sentence ends, overlap runes carried over.

// ParagraphBreak separates paragraphs (a blank line).
var ParagraphBreak = regexp.MustCompile(`\n[ \t]*\n+`)

// ChunkParagraphs splits text into chunks of about size runes, overlapping by
// overlap runes, preferring paragraph boundaries; paragraphs longer than
// size are cut at sentence boundaries when one is near.
func ChunkParagraphs(text string, size, overlap int) []string {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
	var out []string
	var cur []rune
	fresh := false // cur holds content beyond the carried-over overlap
	flush := func() {
		if fresh {
			if s := strings.TrimSpace(string(cur)); s != "" {
				out = append(out, s)
			}
			cur = tailRunes(cur, overlap)
		}
		fresh = false
	}
	for _, para := range ParagraphBreak.Split(text, -1) {
		para = strings.TrimSpace(para)
		if para == "" {
			continue
		}
		p := []rune(para)
		if len(p) > size {
			flush()
			start := 0
			for start < len(p) {
				end := start + size
				if end >= len(p) {
					end = len(p)
				} else {
					end = backToBoundary(p, start+size/2, end)
				}
				piece := p[start:end]
				if s := strings.TrimSpace(string(piece)); s != "" {
					out = append(out, s)
				}
				if end == len(p) {
					break
				}
				start = end - overlap
				if start <= end-size { // overlap >= size would not progress
					start = end
				}
			}
			cur, fresh = tailRunes(p, overlap), false
			continue
		}
		if fresh && len(cur)+2+len(p) > size {
			flush()
		}
		if len(cur) > 0 {
			cur = append(cur, '\n', '\n')
		}
		cur = append(cur, p...)
		fresh = true
	}
	flush()
	return out
}

func tailRunes(r []rune, n int) []rune {
	if n <= 0 {
		return nil
	}
	if len(r) <= n {
		return append([]rune(nil), r...)
	}
	return append([]rune(nil), r[len(r)-n:]...)
}

// backToBoundary returns the cut index in [lo,end]: just after the last
// sentence terminator or newline in that window, else end.
func backToBoundary(p []rune, lo, end int) int {
	for i := end; i > lo; i-- {
		switch p[i-1] {
		case '\n', '。', '！', '？', '；', '.', '!', '?', ';':
			return i
		}
	}
	return end
}
