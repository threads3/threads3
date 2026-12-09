package code

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/threads3/threads3/schema"
)

// MaxImageRefBytes is the largest image a terminal file reference embeds.
const MaxImageRefBytes = 20 << 20

// ExpandMediaRefs extracts @path references to PNG/JPEG/GIF/WebP images.
// Image tokens are removed from the returned text, while all other bytes —
// including newlines, repeated spaces and tabs — are preserved exactly except
// for one following whitespace separator consumed with each removed token. This
// byte-preserving contract matters because interactive users paste multiline
// prompts and code snippets; tokenizing with strings.Fields and joining with
// spaces would silently rewrite the user's instructions before they become
// durable model input.
func ExpandMediaRefs(workdir, input string) (string, []schema.Block, error) {
	type removal struct {
		start int
		end   int
	}
	var removals []removal
	var blocks []schema.Block
	for _, tok := range indexedFields(input) {
		text := input[tok.start:tok.end]
		if !strings.HasPrefix(text, "@") || len(text) == 1 {
			continue
		}
		rel := strings.TrimRight(strings.TrimPrefix(text, "@"), ".,;:")
		if rel == "" {
			continue
		}
		resolved, err := resolveWorkspaceFile(workdir, rel)
		if err != nil {
			return "", nil, err
		}
		st, err := os.Stat(resolved)
		if err != nil {
			return "", nil, fmt.Errorf("@%s: %w", rel, err)
		}
		if st.IsDir() {
			continue
		}
		if st.Size() > MaxImageRefBytes {
			return "", nil, fmt.Errorf("@%s is %d bytes (image limit %d)", rel, st.Size(), MaxImageRefBytes)
		}
		data, err := os.ReadFile(resolved)
		if err != nil {
			return "", nil, fmt.Errorf("@%s: %w", rel, err)
		}
		mt := http.DetectContentType(data)
		if !strings.HasPrefix(mt, "image/") {
			continue
		}
		blocks = append(blocks, schema.Block{Type: schema.BlockImage, MediaType: mt, Data: data, Name: filepath.Base(resolved)})
		start, end := tok.start, tok.end
		if end < len(input) {
			// Prefer the separator after the reference. Removing exactly one
			// separator keeps "look @img please" readable as "look please" while
			// preserving any additional intentional whitespace byte-for-byte.
			if r, size := utf8.DecodeRuneInString(input[end:]); unicode.IsSpace(r) {
				end += size
				// CRLF is one line separator even though it is two whitespace
				// runes. Consuming only the carriage return would leave a bare
				// line feed behind, creating an unintended blank line and mixed
				// line endings in a prompt whose other lines still use CRLF.
				if r == '\r' && strings.HasPrefix(input[end:], "\n") {
					end++
				}
			}
		}
		removals = append(removals, removal{start: start, end: end})
	}
	if len(removals) == 0 {
		return input, nil, nil
	}

	// Copy the original bytes while omitting only the exact token spans that
	// became image blocks. Token spans never overlap because indexedFields scans
	// left to right; all whitespace except the single following separator consumed
	// with an image token remains byte-for-byte intact.
	var out strings.Builder
	out.Grow(len(input))
	last := 0
	for _, r := range removals {
		out.WriteString(input[last:r.start])
		last = r.end
	}
	out.WriteString(input[last:])
	return out.String(), blocks, nil
}

// indexedField is one whitespace-delimited token and its byte span in input.
// Keeping byte spans lets media extraction remove image references without
// reconstructing — and therefore rewriting — the surrounding user text.
type indexedField struct {
	start int
	end   int
}

// indexedFields is a byte-span-preserving equivalent of strings.Fields. It
// uses Unicode whitespace semantics to match strings.Fields exactly, while
// retaining the offsets needed for lossless removal.
func indexedFields(input string) []indexedField {
	var fields []indexedField
	for i := 0; i < len(input); {
		for i < len(input) {
			r, size := utf8.DecodeRuneInString(input[i:])
			if !unicode.IsSpace(r) {
				break
			}
			i += size
		}
		if i >= len(input) {
			break
		}
		start := i
		for i < len(input) {
			r, size := utf8.DecodeRuneInString(input[i:])
			if unicode.IsSpace(r) {
				break
			}
			i += size
		}
		fields = append(fields, indexedField{start: start, end: i})
	}
	return fields
}
