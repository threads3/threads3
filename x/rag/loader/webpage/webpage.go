// Package webpage extracts readable text from HTML documents.
package webpage

import (
	"context"
	"io"
	"iter"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
	"golang.org/x/net/html"
)

// Loader converts an HTML source into one readable text document.
type Loader struct{}

// Load implements xrag.Loader.
func (Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		if src.Open == nil {
			yield(xrag.Document{}, errOpen)
			return
		}
		r, err := src.Open(ctx)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		defer r.Close()
		data, err := io.ReadAll(io.LimitReader(r, 16<<20))
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		text, title, err := Extract(string(data))
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		meta := map[string]any{}
		for k, v := range src.Metadata {
			meta[k] = v
		}
		if title != "" {
			meta["title"] = title
		}
		yield(xrag.Document{ID: src.URI, Content: text, Metadata: meta}, nil)
	}
}

type openError string

func (e openError) Error() string { return string(e) }

const errOpen = openError("webpage: source has no Open")

// Extract returns normalized main text and title.
func Extract(input string) (string, string, error) {
	root, err := html.Parse(strings.NewReader(input))
	if err != nil {
		return "", "", err
	}
	var title string
	var b strings.Builder
	var walk func(*html.Node, bool)
	walk = func(n *html.Node, drop bool) {
		if n.Type == html.ElementNode {
			switch strings.ToLower(n.Data) {
			case "head", "script", "style", "noscript", "svg", "nav", "footer", "aside":
				drop = true
			case "title":
				if title == "" {
					title = strings.TrimSpace(nodeText(n))
				}
			case "p", "div", "article", "section", "main", "li", "h1", "h2", "h3", "h4", "h5", "h6", "br", "tr":
				if !drop {
					b.WriteByte('\n')
				}
			}
		}
		if n.Type == html.TextNode && !drop {
			b.WriteString(n.Data)
			b.WriteByte(' ')
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c, drop)
		}
	}
	walk(root, false)
	return normalize(b.String()), normalize(title), nil
}
func nodeText(n *html.Node) string {
	var b strings.Builder
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.TextNode {
			b.WriteString(c.Data)
		}
	}
	return b.String()
}
func normalize(s string) string { return strings.Join(strings.Fields(s), " ") }

var _ xrag.Loader = Loader{}
