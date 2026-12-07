// Package confluence loads Confluence pages through the REST API.
package confluence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"iter"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Loader loads one Confluence page. Source.URI is a page id or confluence://id.
type Loader struct {
	BaseURL, Username, Token string
	HTTPClient               *http.Client
}

// Load implements xrag.Loader.
func (l Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		if l.BaseURL == "" {
			yield(xrag.Document{}, errors.New("confluence: base URL required"))
			return
		}
		id := strings.TrimPrefix(src.URI, "confluence://")
		u := strings.TrimSuffix(l.BaseURL, "/") + "/wiki/rest/api/content/" + url.PathEscape(id) + "?expand=body.export_view,title"
		var out struct {
			ID    string `json:"id"`
			Title string `json:"title"`
			Body  struct {
				Export struct {
					Value string `json:"value"`
				} `json:"export_view"`
			} `json:"body"`
		}
		if err := l.get(ctx, u, &out); err != nil {
			yield(xrag.Document{}, err)
			return
		}
		meta := map[string]any{"source": "confluence", "title": out.Title}
		for k, v := range src.Metadata {
			meta[k] = v
		}
		yield(xrag.Document{ID: "confluence://" + id, Content: stripHTML(out.Body.Export.Value), Metadata: meta}, nil)
	}
}

var tags = regexp.MustCompile(`(?i)<script[\s\S]*?</script>|<style[\s\S]*?</style>|<[^>]+>`)

func stripHTML(s string) string {
	return strings.Join(strings.Fields(html.UnescapeString(tags.ReplaceAllString(s, " "))), " ")
}

func (l Loader) get(ctx context.Context, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	if l.Username != "" {
		req.SetBasicAuth(l.Username, l.Token)
	} else if l.Token != "" {
		req.Header.Set("authorization", "Bearer "+l.Token)
	}
	client := http.DefaultClient
	if l.HTTPClient != nil {
		client = l.HTTPClient
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("confluence: HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(data, out)
}

var _ xrag.Loader = Loader{}
