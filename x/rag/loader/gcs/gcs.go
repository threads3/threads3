// Package gcs loads Google Cloud Storage objects.
package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"

	xrag "github.com/threads3/threads3/x/rag"
)

// Loader loads one object from gs://bucket/object. Token is an OAuth bearer token.
type Loader struct {
	Token, BaseURL string
	HTTPClient     *http.Client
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
	return "https://storage.googleapis.com"
}

// Load implements xrag.Loader.
func (l Loader) Load(ctx context.Context, src xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		bucket, object, ok := strings.Cut(strings.TrimPrefix(src.URI, "gs://"), "/")
		if !ok || bucket == "" || object == "" {
			yield(xrag.Document{}, errors.New("gcs: URI must be gs://bucket/object"))
			return
		}
		escaped := strings.ReplaceAll(urlQueryEscape(object), "+", "%20")
		u := l.base() + "/storage/v1/b/" + escapedPathSegment(bucket) + "/o/" + escaped + "?alt=media"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		if l.Token != "" {
			req.Header.Set("authorization", "Bearer "+l.Token)
		}
		res, err := l.client().Do(req)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		defer res.Body.Close()
		data, err := io.ReadAll(io.LimitReader(res.Body, 64<<20))
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		if res.StatusCode/100 != 2 {
			yield(xrag.Document{}, fmt.Errorf("gcs: HTTP %d", res.StatusCode))
			return
		}
		meta := map[string]any{"source": "gcs", "bucket": bucket, "object": object}
		for k, v := range src.Metadata {
			meta[k] = v
		}
		yield(xrag.Document{ID: src.URI, Content: string(data), Metadata: meta}, nil)
	}
}
func urlQueryEscape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
func escapedPathSegment(s string) string { return urlQueryEscape(s) }

var _ xrag.Loader = Loader{}
