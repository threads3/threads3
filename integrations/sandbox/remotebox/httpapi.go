package remotebox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// APIError is a non-2xx answer of a provider's HTTP API.
type APIError struct {
	Provider string
	Status   int
	Message  string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s: HTTP %d: %s", e.Provider, e.Status, e.Message)
}

// HTTP is a JSON API client with bearer authentication (the REST
// providers' shared transport; the key never appears in errors).
type HTTP struct {
	Provider string
	BaseURL  string
	Token    string
	Header   map[string]string
	Client   *http.Client
}

// Do sends body (JSON unless it is an io.Reader with contentType set) to
// method BaseURL+path and decodes a JSON answer into out (a *[]byte out
// receives the raw body).
func (h *HTTP) Do(ctx context.Context, method, url string, body any, contentType string, out any) error {
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case io.Reader:
		rd = b
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		rd, contentType = bytes.NewReader(raw), "application/json"
	}
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		url = strings.TrimRight(h.BaseURL, "/") + url
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return err
	}
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	for k, v := range h.Header {
		req.Header.Set(k, v)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	c := h.Client
	if c == nil {
		c = http.DefaultClient
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := strings.TrimSpace(string(b))
		var env struct {
			Message string `json:"message"`
			Error   string `json:"error"`
		}
		if json.Unmarshal(b, &env) == nil && (env.Message != "" || env.Error != "") {
			msg = env.Message
			if msg == "" {
				msg = env.Error
			}
		}
		return &APIError{Provider: h.Provider, Status: resp.StatusCode, Message: msg}
	}
	switch o := out.(type) {
	case nil:
		return nil
	case *[]byte:
		*o, err = readFileBytes(resp.Body, h.Provider)
		return err
	default:
		return json.NewDecoder(resp.Body).Decode(out)
	}
}

// readFileBytes enforces the sandbox file-read cap without turning it into
// silent truncation. A backend Read contract must return the whole file or an
// error: returning exactly the first 64 MiB of a larger file would make patch
// rollback restore corrupt content.
func readFileBytes(r io.Reader, provider string) ([]byte, error) {
	return readFileBytesLimit(r, provider, 64<<20)
}

func readFileBytesLimit(r io.Reader, provider string, max int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, fmt.Errorf("%s: file exceeds the %d MiB read limit", provider, max/(1<<20))
	}
	return data, nil
}
