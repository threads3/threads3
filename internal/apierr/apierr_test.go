package apierr

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/threads3/framework/schema"
)

func resp(status int, headers map[string]string) *http.Response {
	h := http.Header{}
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{StatusCode: status, Header: h}
}

func TestRetryAfterSeconds(t *testing.T) {
	e := FromResponse(resp(429, map[string]string{"Retry-After": "7"}),
		[]byte(`{"error":{"message":"slow"}}`))
	if e.Code != schema.CodeRateLimited || !e.Retryable {
		t.Fatalf("got %+v", e)
	}
	if got, _ := e.Details[RetryAfterKey].(time.Duration); got != 7*time.Second {
		t.Fatalf("retry_after = %v", e.Details)
	}
	if e.Message != "slow" {
		t.Fatalf("message = %q", e.Message)
	}
}

func TestRetryAfterHTTPDate(t *testing.T) {
	d := time.Now().Add(2 * time.Second).UTC().Format(http.TimeFormat)
	e := FromResponse(resp(429, map[string]string{"Retry-After": d}), nil)
	got, _ := e.Details[RetryAfterKey].(time.Duration)
	if got <= 0 || got > 3*time.Second {
		t.Fatalf("retry_after = %v", got)
	}
}

func TestRetryAfterMissing(t *testing.T) {
	e := FromResponse(resp(429, nil), nil)
	if e.Details != nil {
		t.Fatalf("details = %v", e.Details)
	}
}

func TestMapping(t *testing.T) {
	tests := []struct {
		status    int
		body      string
		wantCode  schema.Code
		wantRetry bool
	}{
		{400, `{"error":{"message":"bad input"}}`, schema.CodeInvalidInput, false},
		{400, `prompt is too long: 300000 tokens`, schema.CodeContextOverflow, false},
		{400, `{"error":{"code":"context_length_exceeded"}}`, schema.CodeContextOverflow, false},
		{401, `{}`, schema.CodePolicyDenied, false},
		{403, `{}`, schema.CodePolicyDenied, false},
		{404, `{}`, schema.CodeNotFound, false},
		{429, `{}`, schema.CodeRateLimited, true},
		{500, `oops`, schema.CodeProviderUnavailable, true},
		{503, `oops`, schema.CodeProviderUnavailable, true},
		{529, `oops`, schema.CodeProviderUnavailable, true},
		{418, `teapot`, schema.CodeInvalidInput, false},
	}
	for _, tt := range tests {
		e := FromResponse(resp(tt.status, nil), []byte(tt.body))
		if e.Code != tt.wantCode || e.Retryable != tt.wantRetry {
			t.Errorf("status %d: got %v retry=%v, want %v retry=%v",
				tt.status, e.Code, e.Retryable, tt.wantCode, tt.wantRetry)
		}
	}
}

func TestNetError(t *testing.T) {
	e := NetError(errors.New("conn reset"))
	if e.Code != schema.CodeProviderUnavailable || !e.Retryable {
		t.Fatalf("got %+v", e)
	}
	e = NetError(errors.Join(errors.New("x"), context.Canceled))
	if e.Code != schema.CodeCancelled {
		t.Fatalf("got %+v", e)
	}
}
