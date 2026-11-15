// Package cloudauth authorizes model requests with cloud identities —
// cached OAuth tokens (Google Application Default Credentials, Azure
// Entra ID) and fixed headers — on the standard library only. Secrets
// come from environment variables or the credential files the cloud
// tools write; they are never logged or put into errors.
package cloudauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/model"
)

// TokenSource returns a bearer token.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// Fetch obtains a fresh token and its expiry.
type Fetch func(ctx context.Context) (token string, expiry time.Time, err error)

// Cached is a TokenSource calling fetch when the cached token is missing
// or expires within a minute (one fetch at a time).
func Cached(fetch Fetch) TokenSource { return &cached{fetch: fetch} }

type cached struct {
	fetch  Fetch
	mu     sync.Mutex
	token  string
	expiry time.Time
}

func (c *cached) Token(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Until(c.expiry) > time.Minute {
		return c.token, nil
	}
	tok, exp, err := c.fetch(ctx)
	if err != nil {
		return "", err
	}
	if exp.IsZero() {
		exp = time.Now().Add(time.Hour)
	}
	c.token, c.expiry = tok, exp
	return tok, nil
}

// Static is a fixed token.
type Static string

// Token returns s.
func (s Static) Token(context.Context) (string, error) { return string(s), nil }

// Bearer authorizes with "Authorization: Bearer <token>".
func Bearer(ts TokenSource) model.Authorizer {
	return model.AuthorizerFunc(func(ctx context.Context, req *http.Request, _ []byte) error {
		tok, err := ts.Token(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("authorization", "Bearer "+tok)
		return nil
	})
}

// Header authorizes with a fixed header (e.g. Azure's api-key).
func Header(name, value string) model.Authorizer {
	return model.AuthorizerFunc(func(_ context.Context, req *http.Request, _ []byte) error {
		req.Header.Set(name, value)
		return nil
	})
}

// tokenResponse is an OAuth 2.0 token endpoint answer.
type tokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// postForm sends an OAuth token request and decodes the answer; errors
// name the endpoint and the server's error code, never the secrets sent.
func postForm(ctx context.Context, client *http.Client, endpoint string, form url.Values) (string, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("content-type", "application/x-www-form-urlencoded")
	return doToken(client, req)
}

func doToken(client *http.Client, req *http.Request) (string, time.Time, error) {
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("token request to %s: %w", req.URL.Host, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var tr tokenResponse
	_ = json.Unmarshal(raw, &tr)
	if resp.StatusCode != http.StatusOK || tr.AccessToken == "" {
		msg := tr.Error
		if tr.Description != "" {
			msg += ": " + tr.Description
		}
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return "", time.Time{}, fmt.Errorf("token request to %s failed (%d): %s", req.URL.Host, resp.StatusCode, msg)
	}
	exp := time.Time{}
	if tr.ExpiresIn > 0 {
		exp = time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second)
	}
	return tr.AccessToken, exp, nil
}

// ErrNoCredentials: no credentials were found.
var ErrNoCredentials = errors.New("no credentials found")
