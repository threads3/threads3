// Package s3 loads objects through the S3 REST API.
package s3

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"sort"
	"strings"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
)

// Credentials are AWS access keys.
type Credentials struct{ AccessKeyID, SecretAccessKey, SessionToken string }

// Loader loads one object from s3://bucket/key.
type Loader struct {
	Region, Endpoint string
	Credentials      Credentials
	Unsigned         bool
	HTTPClient       *http.Client
	Now              func() time.Time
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
		bucket, key, ok := strings.Cut(strings.TrimPrefix(src.URI, "s3://"), "/")
		if !ok || bucket == "" || key == "" {
			yield(xrag.Document{}, errors.New("s3: URI must be s3://bucket/key"))
			return
		}
		if !validBucket(bucket) {
			yield(xrag.Document{}, errors.New("s3: invalid bucket name"))
			return
		}
		endpoint := l.Endpoint
		if endpoint == "" {
			region := l.Region
			if region == "" {
				region = "us-east-1"
			}
			if hostStyleBucket(bucket) {
				endpoint = "https://" + bucket + ".s3." + region + ".amazonaws.com"
			} else {
				endpoint = "https://s3." + region + ".amazonaws.com/" + bucket
			}
		} else {
			endpoint = strings.TrimSuffix(endpoint, "/") + "/" + bucket
		}
		u := endpoint + "/" + escapeKey(key)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			yield(xrag.Document{}, err)
			return
		}
		if !l.Unsigned {
			if l.Credentials.AccessKeyID == "" || l.Credentials.SecretAccessKey == "" {
				yield(xrag.Document{}, errors.New("s3: credentials required"))
				return
			}
			now := time.Now()
			if l.Now != nil {
				now = l.Now()
			}
			sign(req, nil, l.Credentials, l.Region, "s3", now)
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
			yield(xrag.Document{}, fmt.Errorf("s3: HTTP %d", res.StatusCode))
			return
		}
		meta := map[string]any{"source": "s3", "bucket": bucket, "key": key}
		for k, v := range src.Metadata {
			meta[k] = v
		}
		yield(xrag.Document{ID: src.URI, Content: string(data), Metadata: meta}, nil)
	}
}
func validBucket(bucket string) bool {
	if len(bucket) < 3 || len(bucket) > 63 {
		return false
	}
	for i, c := range []byte(bucket) {
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !alnum && c != '.' && c != '-' && c != '_' {
			return false
		}
		if (i == 0 || i == len(bucket)-1) && !alnum {
			return false
		}
	}
	return true
}

func hostStyleBucket(bucket string) bool {
	for _, c := range []byte(bucket) {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i := range parts {
		parts[i] = uriEncode(parts[i])
	}
	return strings.Join(parts, "/")
}

func sign(req *http.Request, body []byte, c Credentials, region, service string, now time.Time) {
	if region == "" {
		region = "us-east-1"
	}
	amzDate := now.UTC().Format("20060102T150405Z")
	day := amzDate[:8]
	payload := sha256Hex(body)
	req.Header.Set("x-amz-content-sha256", payload)
	req.Header.Set("x-amz-date", amzDate)
	if c.SessionToken != "" {
		req.Header.Set("x-amz-security-token", c.SessionToken)
	}
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	headers := map[string]string{"host": host}
	for _, h := range []string{"x-amz-content-sha256", "x-amz-date", "x-amz-security-token"} {
		if v := req.Header.Get(h); v != "" {
			headers[h] = strings.TrimSpace(v)
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonHeaders strings.Builder
	for _, k := range names {
		canonHeaders.WriteString(k + ":" + headers[k] + "\n")
	}
	signed := strings.Join(names, ";")
	canonical := strings.Join([]string{req.Method, canonicalURI(req), canonicalQuery(req), canonHeaders.String(), signed, payload}, "\n")
	scope := day + "/" + region + "/" + service + "/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + sha256Hex([]byte(canonical))
	key := hmacSHA256([]byte("AWS4"+c.SecretAccessKey), day)
	key = hmacSHA256(key, region)
	key = hmacSHA256(key, service)
	key = hmacSHA256(key, "aws4_request")
	req.Header.Set("authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s", c.AccessKeyID, scope, signed, hex.EncodeToString(hmacSHA256(key, toSign))))
}
func canonicalURI(req *http.Request) string {
	p := req.URL.EscapedPath()
	if p == "" {
		return "/"
	}
	return p
}
func canonicalQuery(req *http.Request) string {
	q := req.URL.Query()
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), q[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, uriEncode(k)+"="+uriEncode(v))
		}
	}
	return strings.Join(parts, "&")
}
func uriEncode(s string) string {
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
func sha256Hex(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

var _ xrag.Loader = Loader{}
