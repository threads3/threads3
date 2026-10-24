// Package apierr maps provider HTTP failures to schema errors. Both model
// adapters share the mapping rules from the design doc: 429 is retryable
// rate_limited (with Retry-After), 5xx/529 and transport errors are
// retryable provider_unavailable, 400 is invalid_input (or context_overflow
// when the message says the prompt is too long), 401/403 are
// non-retryable policy_denied.
package apierr

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/framework/schema"
)

// RetryAfterKey is the Details key carrying a provider-supplied
// time.Duration retry hint.
const RetryAfterKey = "retry_after"

// FromResponse converts a non-2xx HTTP response into a *schema.Error. The
// body should be the (possibly truncated) response payload.
func FromResponse(resp *http.Response, body []byte) *schema.Error {
	msg := errorMessage(body)
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	e := &schema.Error{Message: msg, EffectKnown: true}
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		e.Code = schema.CodeRateLimited
		e.Retryable = true
		if d := RetryAfter(resp.Header); d > 0 {
			e.Details = map[string]any{RetryAfterKey: d}
		}
	case resp.StatusCode == http.StatusBadRequest:
		if isContextOverflow(body) {
			e.Code = schema.CodeContextOverflow
		} else {
			e.Code = schema.CodeInvalidInput
		}
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		e.Code = schema.CodePolicyDenied
	case resp.StatusCode == http.StatusNotFound:
		e.Code = schema.CodeNotFound
	case resp.StatusCode >= 500 || resp.StatusCode == 529:
		e.Code = schema.CodeProviderUnavailable
		e.Retryable = true
	case resp.StatusCode >= 400:
		e.Code = schema.CodeInvalidInput
	default:
		e.Code = schema.CodeInternal
	}
	return e
}

// NetError converts a transport-layer failure into a retryable
// provider_unavailable error, preserving context cancellation.
func NetError(err error) *schema.Error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return schema.Wrap(err, schema.CodeCancelled, "context done")
	}
	e := schema.Wrap(err, schema.CodeProviderUnavailable, "request failed")
	return e
}

// errorMessage extracts "error.message" from a JSON error body, falling
// back to a trimmed snippet of the raw payload.
func errorMessage(body []byte) string {
	var parsed struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &parsed) == nil {
		if parsed.Error.Message != "" {
			return parsed.Error.Message
		}
		if parsed.Message != "" {
			return parsed.Message
		}
	}
	s := strings.TrimSpace(string(body))
	if len(s) > 256 {
		s = s[:256]
	}
	return s
}

// isContextOverflow reports whether a 400 body indicates the prompt
// exceeded the context window.
func isContextOverflow(body []byte) bool {
	s := strings.ToLower(string(body))
	return strings.Contains(s, "prompt is too long") ||
		strings.Contains(s, "context length") ||
		strings.Contains(s, "context window") ||
		strings.Contains(s, "context_length_exceeded")
}

// RetryAfter parses a Retry-After response header (delta-seconds or
// HTTP-date) into a duration.
func RetryAfter(h http.Header) time.Duration {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil {
		return time.Duration(secs * float64(time.Second))
	}
	if t, err := http.ParseTime(v); err == nil {
		return time.Until(t)
	}
	return 0
}
