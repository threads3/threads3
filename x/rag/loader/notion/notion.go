// Package notion loads Notion pages through the Notion API.
package notion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Loader loads a page/block tree as one document. Source.URI is a block or page id
// (notion://id or a bare id).
type Loader struct {
	Token, BaseURL, Version string
	Depth                   int
	HTTPClient              *http.Client
}

func (l Loader) client() *http.Client {
	if l.HTTPClient != nil {
		return l.HTTPClient
	}
	return http.DefaultClient
}
func (l Loader) base() string {
	if l.BaseURL != "" {
		return strings.TrimSuffix(l.BaseURL, "/")
	}
	return "https://api.notion.com"
}

// Load implements xrag.Loader.
func (l Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		id := strings.TrimPrefix(src.URI, "notion://")
		if id == "" {
			yield(xrag.Document{}, errors.New("notion: empty page id"))
			return
		}
		depth := l.Depth
		if depth == 0 {
			depth = 3
		}
		var b strings.Builder
		if err := l.walk(ctx, &b, id, depth); err != nil {
			yield(xrag.Document{}, err)
			return
		}
		meta := map[string]any{"source": "notion"}
		for k, v := range src.Metadata {
			meta[k] = v
		}
		yield(xrag.Document{ID: "notion://" + id, Content: strings.TrimSpace(b.String()), Metadata: meta}, nil)
	}
}

func (l Loader) walk(ctx context.Context, b *strings.Builder, id string, depth int) error {
	if depth < 0 {
		return nil
	}
	start := ""
	for {
		u := l.base() + "/v1/blocks/" + url.PathEscape(id) + "/children?page_size=100"
		if start != "" {
			u += "&start_cursor=" + url.QueryEscape(start)
		}
		var out struct {
			Results []map[string]any `json:"results"`
			HasMore bool             `json:"has_more"`
			Next    string           `json:"next_cursor"`
		}
		if err := l.get(ctx, u, &out); err != nil {
			return err
		}
		for _, block := range out.Results {
			typ, _ := block["type"].(string)
			data, _ := block[typ].(map[string]any)
			text := richText(data["rich_text"])
			if text != "" {
				fmt.Fprintln(b, text)
			}
			if child, ok := data["title"].(string); ok && child != "" {
				fmt.Fprintln(b, child)
			}
			if has, _ := block["has_children"].(bool); has && depth > 0 {
				if bid, ok := block["id"].(string); ok {
					if err := l.walk(ctx, b, bid, depth-1); err != nil {
						return err
					}
				}
			}
		}
		if !out.HasMore || out.Next == "" {
			return nil
		}
		start = out.Next
	}
}

func richText(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	var b strings.Builder
	for _, item := range arr {
		m, _ := item.(map[string]any)
		s, _ := m["plain_text"].(string)
		b.WriteString(s)
	}
	return b.String()
}

func (l Loader) get(ctx context.Context, u string, out any) error {
	if l.Token == "" {
		return errors.New("notion: token required")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("authorization", "Bearer "+l.Token)
	version := l.Version
	if version == "" {
		version = "2022-06-28"
	}
	req.Header.Set("notion-version", version)
	res, err := l.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("notion: HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(data, out)
}

var _ xrag.Loader = Loader{}
