// Package github loads repository files through the GitHub REST API.
package github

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

// Loader loads a file or directory. Source.URI is github://owner/repo[/path] or
// https://github.com/owner/repo[/blob/ref/path].
var errStop = errors.New("github: iteration stopped")

type Loader struct {
	Token, APIBase string
	MaxFiles       int
	HTTPClient     *http.Client
}

func (l Loader) api() string {
	if l.APIBase != "" {
		return strings.TrimSuffix(l.APIBase, "/")
	}
	return "https://api.github.com"
}
func (l Loader) client() *http.Client {
	if l.HTTPClient != nil {
		return l.HTTPClient
	}
	return http.DefaultClient
}

// Load implements xrag.Loader.
func (l Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		owner, repo, path, ref, err := parseURI(src.URI)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		max := l.MaxFiles
		if max <= 0 {
			max = 200
		}
		count := 0
		var walk func(string) error
		walk = func(p string) error {
			if count >= max {
				return nil
			}
			u := l.api() + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/contents"
			if p != "" {
				u += "/" + escapePath(p)
			}
			var raw json.RawMessage
			if ref != "" {
				u += "?ref=" + url.QueryEscape(ref)
			}
			if err := l.get(ctx, u, &raw); err != nil {
				return err
			}
			var entries []struct {
				Name        string `json:"name"`
				Path        string `json:"path"`
				Type        string `json:"type"`
				DownloadURL string `json:"download_url"`
			}
			if err := json.Unmarshal(raw, &entries); err == nil && len(entries) > 0 {
				for _, e := range entries {
					if e.Type == "dir" {
						if err := walk(e.Path); err != nil {
							return err
						}
					} else if e.Type == "file" && count < max {
						count++
						if err := l.file(ctx, e.Path, ref, src, yield); err != nil {
							return err
						}
					}
				}
				return nil
			}
			count++
			return l.file(ctx, path, ref, src, yield)
		}
		if err := walk(path); err != nil && !errors.Is(err, errStop) {
			yield(xrag.Document{}, err)
		}
	}
}
func escapePath(p string) string {
	parts := strings.Split(p, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}
func parseURI(u string) (string, string, string, string, error) {
	u = strings.TrimPrefix(u, "github://")
	u = strings.TrimPrefix(u, "https://github.com/")
	parts := strings.Split(strings.Trim(u, "/"), "/")
	if len(parts) < 2 {
		return "", "", "", "", errors.New("github: URI must include owner/repo")
	}
	owner, repo := parts[0], parts[1]
	path, ref := "", ""
	if len(parts) > 2 {
		if parts[2] == "blob" && len(parts) > 4 {
			ref = parts[3]
			path = strings.Join(parts[4:], "/")
		} else {
			path = strings.Join(parts[2:], "/")
		}
	}
	return owner, repo, path, ref, nil
}
func (l Loader) file(ctx context.Context, path, ref string, src xrag.Source, yield func(xrag.Document, error) bool) error {
	owner, repo, _, _, _ := parseURI(src.URI)
	u := l.api() + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/contents/" + escapePath(path)
	if ref != "" {
		u += "?ref=" + url.QueryEscape(ref)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("accept", "application/vnd.github.raw+json")
	if l.Token != "" {
		req.Header.Set("authorization", "Bearer "+l.Token)
	}
	res, err := l.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("github: HTTP %d", res.StatusCode)
	}
	meta := map[string]any{"source": "github", "path": path}
	for k, v := range src.Metadata {
		meta[k] = v
	}
	if !yield(xrag.Document{ID: "github://" + owner + "/" + repo + "/" + path, Content: string(data), Metadata: meta}, nil) {
		return errStop
	}
	return nil
}
func (l Loader) get(ctx context.Context, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	if l.Token != "" {
		req.Header.Set("authorization", "Bearer "+l.Token)
	}
	res, err := l.client().Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("github: HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(data, out)
}

var _ xrag.Loader = Loader{}
