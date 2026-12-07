package rag

import (
	"context"
	"iter"
	"strconv"
	"strings"
)

func transformMetadata(d Document, parent string, extra map[string]any) map[string]any {
	meta := map[string]any{}
	for k, v := range d.Metadata {
		meta[k] = v
	}
	for k, v := range extra {
		meta[k] = v
	}
	if parent != "" {
		meta[MetaParentID] = parent
	}
	return meta
}

// MarkdownTransformer splits Markdown at ATX headings. Each section becomes
// one document with heading metadata; content before the first heading keeps
// the input document ID suffix #1.
type MarkdownTransformer struct{}

// Transform implements Transformer.
func (MarkdownTransformer) Transform(_ context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		for d, err := range docs {
			if err != nil {
				if !yield(Document{}, err) {
					return
				}
				continue
			}
			type section struct {
				heading string
				level   int
				text    strings.Builder
			}
			sections := []section{{}}
			for _, line := range strings.Split(strings.ReplaceAll(d.Content, "\r\n", "\n"), "\n") {
				trim := strings.TrimSpace(line)
				level := 0
				for level < len(trim) && trim[level] == '#' {
					level++
				}
				if level > 0 && level <= 6 && level < len(trim) && trim[level] == ' ' {
					sections = append(sections, section{heading: strings.TrimSpace(trim[level+1:]), level: level})
					continue
				}
				sections[len(sections)-1].text.WriteString(line)
				sections[len(sections)-1].text.WriteByte('\n')
			}
			n := 0
			for _, sec := range sections {
				text := strings.TrimSpace(sec.text.String())
				if text == "" && sec.heading == "" {
					continue
				}
				n++
				out := d
				out.ID = d.ID + "#" + strconv.Itoa(n)
				if sec.heading != "" {
					out.Content = sec.heading + "\n\n" + text
				} else {
					out.Content = text
				}
				extra := map[string]any{"markdown_section": n}
				if sec.heading != "" {
					extra["heading"] = sec.heading
					extra["heading_level"] = sec.level
				}
				out.Metadata = transformMetadata(d, d.ID, extra)
				if !yield(out, nil) {
					return
				}
			}
		}
	}
}
