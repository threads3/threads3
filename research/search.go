package research

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Hit is one search result.
type Hit struct {
	Locator string `json:"locator"`
	Title   string `json:"title"`
	Snippet string `json:"snippet"`
}

// Searcher finds candidate sources for a query.
type Searcher interface {
	Search(ctx context.Context, query string, limit int) ([]Hit, error)
}

// CorpusSearcher ranks local .txt/.md files under Root by query term
// frequency (case-insensitive). Locators are "corpus:<relative path>".
type CorpusSearcher struct{ Root string }

// Search implements Searcher.
func (c CorpusSearcher) Search(ctx context.Context, query string, limit int) ([]Hit, error) {
	terms := strings.Fields(strings.ToLower(query))
	type scored struct {
		hit   Hit
		score int
	}
	var all []scored
	err := filepath.WalkDir(c.Root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		ext := strings.ToLower(filepath.Ext(p))
		if ext != ".txt" && ext != ".md" {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		low := strings.ToLower(string(b))
		score := 0
		for _, t := range terms {
			score += strings.Count(low, t)
		}
		if score == 0 {
			return nil
		}
		rel, _ := filepath.Rel(c.Root, p)
		all = append(all, scored{Hit{Locator: "corpus:" + filepath.ToSlash(rel),
			Title: firstLine(string(b)), Snippet: snippet(string(b), terms)}, score})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].score > all[j].score })
	var out []Hit
	for i, s := range all {
		if limit > 0 && i >= limit {
			break
		}
		out = append(out, s.hit)
	}
	return out, nil
}

func firstLine(s string) string {
	l, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return strings.TrimLeft(strings.TrimSpace(l), "# ")
}

func snippet(text string, terms []string) string {
	low := strings.ToLower(text)
	idx := -1
	for _, t := range terms {
		if i := strings.Index(low, t); i >= 0 && (idx < 0 || i < idx) {
			idx = i
		}
	}
	if idx < 0 {
		idx = 0
	}
	start := idx - 80
	if start < 0 {
		start = 0
	}
	r := []rune(text[start:])
	if len(r) > 240 {
		r = r[:240]
	}
	return strings.Join(strings.Fields(string(r)), " ")
}

// SearXNG queries a SearXNG instance's JSON API.
type SearXNG struct {
	BaseURL string
	Client  *http.Client
}

// Search implements Searcher.
func (s SearXNG) Search(ctx context.Context, query string, limit int) ([]Hit, error) {
	hc := s.Client
	if hc == nil {
		hc = http.DefaultClient
	}
	u := strings.TrimRight(s.BaseURL, "/") + "/search?format=json&q=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("searxng: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Results []struct {
			URL, Title, Content string
		} `json:"results"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, err
	}
	var hits []Hit
	for i, r := range out.Results {
		if limit > 0 && i >= limit {
			break
		}
		hits = append(hits, Hit{Locator: r.URL, Title: r.Title, Snippet: r.Content})
	}
	return hits, nil
}
