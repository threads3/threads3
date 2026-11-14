// Package pdf extracts the text of PDF files for package rag: our own
// content-stream walker with ToUnicode CMap decoding (Type0/CID fonts),
// NFKC-normalized, falling back to the parser's plain text per page; empty
// or garbled output (scans, fonts without a usable map) is refused.
// Importing it registers the ".pdf" loader in rag.Loaders.
package pdf

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	lpdf "github.com/ledongthuc/pdf"

	"github.com/threads3/framework/rag"
)

// ErrNoText reports a PDF without extractable text (a scan, or fonts
// without a usable Unicode map).
var ErrNoText = errors.New("pdf: no extractable text (a scanned document or special fonts)")

func init() { rag.Loaders[".pdf"] = Load }

// Extract returns the text of each page (an unreadable page is "").
func Extract(data []byte) (pages []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			pages, err = nil, fmt.Errorf("pdf: cannot parse: %v", r)
		}
	}()
	r, err := lpdf.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("pdf: cannot parse: %w", err)
	}
	fonts := map[string]*lpdf.Font{}
	var all strings.Builder
	for i := 1; i <= r.NumPage(); i++ {
		p := r.Page(i)
		if p.V.IsNull() {
			pages = append(pages, "")
			continue
		}
		t := pageSafe(p)
		if t == "" { // nothing from our interpreter: fall back to the library's text
			if lt, perr := p.GetPlainText(fonts); perr == nil {
				t = strings.TrimSpace(lt)
			}
		}
		pages = append(pages, t)
		all.WriteString(t)
		all.WriteString("\n\n")
	}
	if Garbled(all.String()) {
		return nil, ErrNoText
	}
	return pages, nil
}

// Load is the rag loader: one document per file, its pages joined, the
// page count in Metadata["pages"].
func Load(path string, data []byte) ([]rag.Document, error) {
	pages, err := Extract(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return []rag.Document{{ID: path, Source: path, Text: strings.TrimSpace(strings.Join(pages, "\n\n")),
		Metadata: map[string]any{"pages": len(pages)}}}, nil
}

// pageSafe extracts one page's text; a malformed page yields "".
func pageSafe(p lpdf.Page) (t string) {
	defer func() {
		if recover() != nil {
			t = ""
		}
	}()
	return pageText(p)
}

// Garbled reports whether text is empty or mostly replacement/control
// characters or glyph-id noise (a font without a usable ToUnicode map).
func Garbled(s string) bool {
	var total, bad, letters int
	for _, r := range s {
		if unicode.IsSpace(r) && r != '\x03' {
			continue
		}
		total++
		switch {
		case r == utf8.RuneError, unicode.IsControl(r), r == '\x03', unicode.Is(unicode.Co, r):
			bad++
		case unicode.IsLetter(r):
			letters++
		}
	}
	if total == 0 {
		return true
	}
	if float64(bad)/float64(total) > 0.05 {
		return true
	}
	// Latin text whose words contain no vowels at all is glyph-id noise.
	return letters > 20 && !plausibleText(s)
}

func plausibleText(s string) bool {
	var cjk, latin, vowels int
	for _, r := range s {
		switch {
		case isCJK(r):
			cjk++
		case r < 128 && unicode.IsLetter(r):
			latin++
			if strings.ContainsRune("aeiouAEIOU", r) {
				vowels++
			}
		}
	}
	if cjk > 0 && cjk*2 >= latin {
		return true
	}
	return latin == 0 || float64(vowels)/float64(latin) > 0.15
}

func isCJK(r rune) bool {
	return unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r)
}
