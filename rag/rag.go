// Package rag is retrieval-augmented generation on the kv store:
// document loaders (text, Markdown, HTML, CSV, JSON, whole directories),
// a recursive text splitter, an Index that stores chunks in any
// kv.Store (in memory, SQLite, PostgreSQL with pgvector, MySQL) and
// ranks them by meaning (the store's Embedder) or by words, and a
// `search_documents` tool for agents. Stdlib only.
package rag

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/threads3/threads3/internal/htmltext"
)

// Document is a loaded text with its source and metadata.
type Document struct {
	// ID identifies the document (default: its source path).
	ID       string         `json:"id"`
	Text     string         `json:"text"`
	Source   string         `json:"source,omitempty"`
	Title    string         `json:"title,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// Loader turns a file's bytes into documents (one file may yield several:
// one per CSV row, one per JSON array item).
type Loader func(path string, data []byte) ([]Document, error)

// Loaders by file extension; LoadFile and LoadDir use them. Hosts add
// formats (PDF, DOCX …) by registering more.
var Loaders = map[string]Loader{
	".txt":      LoadText,
	".md":       LoadText,
	".markdown": LoadText,
	".html":     LoadHTML,
	".htm":      LoadHTML,
	".csv":      LoadCSV,
	".json":     LoadJSON,
	".jsonl":    LoadJSON,
}

// MaxFileSize bounds a loaded file (default 16 MiB).
var MaxFileSize int64 = 16 << 20

// ErrUnsupported reports a file type no Loader handles.
var ErrUnsupported = errors.New("rag: unsupported file type")

// LoadText loads a UTF-8 text or Markdown file (a Markdown `# Title`
// becomes the title).
func LoadText(path string, data []byte) ([]Document, error) {
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("rag: %s is not UTF-8 text", path)
	}
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	d := Document{ID: path, Source: path, Text: text}
	for _, line := range strings.SplitN(text, "\n", 20) {
		if t, ok := strings.CutPrefix(strings.TrimSpace(line), "# "); ok {
			d.Title = strings.TrimSpace(t)
			break
		}
	}
	return []Document{d}, nil
}

// LoadHTML loads an HTML page as text (scripts and styles dropped).
func LoadHTML(path string, data []byte) ([]Document, error) {
	title, text := htmltext.Convert(string(data))
	return []Document{{ID: path, Source: path, Title: title, Text: text}}, nil
}

// LoadCSV loads one document per row: "column: value" lines; the header
// row names the columns.
func LoadCSV(path string, data []byte) ([]Document, error) {
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	rows, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("rag: %s: %w", path, err)
	}
	if len(rows) < 2 {
		return nil, nil
	}
	head := rows[0]
	var out []Document
	for i, row := range rows[1:] {
		var b strings.Builder
		meta := map[string]any{"row": i + 1}
		for j, v := range row {
			name := fmt.Sprintf("column%d", j+1)
			if j < len(head) && head[j] != "" {
				name = head[j]
			}
			fmt.Fprintf(&b, "%s: %s\n", name, v)
		}
		out = append(out, Document{ID: fmt.Sprintf("%s#%d", path, i+1), Source: path, Text: strings.TrimSpace(b.String()), Metadata: meta})
	}
	return out, nil
}

// LoadJSON loads a JSON array (one document per item), a JSON object, or
// JSON Lines. An item's "text" / "content" field is the text, its other
// fields are metadata; any other value is indented as text.
func LoadJSON(path string, data []byte) ([]Document, error) {
	var items []json.RawMessage
	trimmed := bytes.TrimSpace(data)
	switch {
	case len(trimmed) > 0 && trimmed[0] == '[':
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("rag: %s: %w", path, err)
		}
	case strings.HasSuffix(path, ".jsonl") || !json.Valid(trimmed):
		for _, line := range bytes.Split(trimmed, []byte("\n")) {
			if line = bytes.TrimSpace(line); len(line) > 0 {
				items = append(items, json.RawMessage(line))
			}
		}
	default:
		items = []json.RawMessage{trimmed}
	}
	var out []Document
	for i, it := range items {
		d := Document{ID: fmt.Sprintf("%s#%d", path, i+1), Source: path}
		if len(items) == 1 {
			d.ID = path
		}
		var obj map[string]any
		if json.Unmarshal(it, &obj) == nil {
			for _, k := range []string{"text", "content", "body"} {
				if s, ok := obj[k].(string); ok {
					d.Text = s
					delete(obj, k)
					break
				}
			}
			if t, ok := obj["title"].(string); ok {
				d.Title = t
			}
			if d.Text != "" {
				d.Metadata = obj
			}
		}
		if d.Text == "" {
			var buf bytes.Buffer
			if json.Indent(&buf, it, "", "  ") != nil {
				return nil, fmt.Errorf("rag: %s: item %d is not JSON", path, i+1)
			}
			d.Text = buf.String()
		}
		out = append(out, d)
	}
	return out, nil
}

// LoadFile loads one file with the Loader of its extension.
func LoadFile(path string) ([]Document, error) {
	ld, ok := Loaders[strings.ToLower(filepath.Ext(path))]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnsupported, path)
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if st.Size() > MaxFileSize {
		return nil, fmt.Errorf("rag: %s is larger than %d bytes", path, MaxFileSize)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ld(path, data)
}

// LoadDir loads every supported file under dir (hidden entries skipped),
// in path order; patterns (filepath.Match on the base name, e.g. "*.md")
// narrow the files when given.
func LoadDir(dir string, patterns ...string) ([]Document, error) {
	var paths []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p != dir && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if _, ok := Loaders[strings.ToLower(filepath.Ext(p))]; !ok {
			return nil
		}
		if len(patterns) > 0 {
			hit := false
			for _, pat := range patterns {
				if ok, _ := filepath.Match(pat, d.Name()); ok {
					hit = true
				}
			}
			if !hit {
				return nil
			}
		}
		paths = append(paths, p)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	var out []Document
	for _, p := range paths {
		ds, err := LoadFile(p)
		if err != nil {
			return nil, err
		}
		out = append(out, ds...)
	}
	return out, nil
}

// Splitter cuts texts into chunks of about Size runes with Overlap runes
// repeated between neighbours, preferring paragraph, then line, then
// sentence, then word boundaries (LangChain's RecursiveCharacterTextSplitter).
type Splitter struct {
	Size    int // default 1000
	Overlap int // 0 = min(100, Size/10); negative = none; capped at Size/2
}

var separators = []string{"\n\n", "\n", "。", "！", "？", ". ", "! ", "? ", "；", "; ", "，", ", ", " "}

// Split returns the chunks of text (trimmed, none empty).
func (s Splitter) Split(text string) []string {
	size, overlap := s.Size, s.Overlap
	if size <= 0 {
		size = 1000
	}
	switch {
	case overlap == 0:
		overlap = min(100, size/10)
	case overlap < 0: // no overlap
		overlap = 0
	}
	overlap = min(overlap, size/2)
	var out []string
	for _, piece := range s.pieces(strings.TrimSpace(text), size, 0) {
		if p := strings.TrimSpace(piece); p != "" {
			out = append(out, p)
		}
	}
	if overlap == 0 || len(out) < 2 {
		return out
	}
	with := make([]string, len(out))
	with[0] = out[0]
	for i := 1; i < len(out); i++ {
		prev := []rune(out[i-1])
		tail := string(prev[max(0, len(prev)-overlap):])
		if k := strings.IndexAny(tail, " \n"); k >= 0 && k < len(tail)-1 {
			tail = tail[k+1:] // start the overlap at a word
		}
		with[i] = strings.TrimSpace(tail) + " " + out[i]
	}
	return with
}

// pieces splits text on the first separator that occurs, packing parts
// into chunks of at most size runes; parts still too long recurse with the
// next separator, and a part with none is cut by runes.
func (s Splitter) pieces(text string, size, level int) []string {
	if utf8.RuneCountInString(text) <= size {
		return []string{text}
	}
	for ; level < len(separators); level++ {
		if strings.Contains(text, separators[level]) {
			break
		}
	}
	if level == len(separators) {
		r := []rune(text)
		var out []string
		for i := 0; i < len(r); i += size {
			out = append(out, string(r[i:min(i+size, len(r))]))
		}
		return out
	}
	sep := separators[level]
	parts := strings.SplitAfter(text, sep)
	var out []string
	var cur strings.Builder
	n := 0
	for _, p := range parts {
		pn := utf8.RuneCountInString(p)
		if pn > size {
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
				n = 0
			}
			out = append(out, s.pieces(p, size, level+1)...)
			continue
		}
		if n+pn > size && cur.Len() > 0 {
			out = append(out, cur.String())
			cur.Reset()
			n = 0
		}
		cur.WriteString(p)
		n += pn
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

// ErrNoStore reports an Index without a store.
var ErrNoStore = errors.New("rag: index needs a store")

// check reports an unusable index.
func (ix *Index) check(ctx context.Context) error {
	if ix == nil || ix.Store == nil {
		return ErrNoStore
	}
	return ctx.Err()
}
