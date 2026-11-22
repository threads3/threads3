package schema

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestErrorf(t *testing.T) {
	e := Errorf(CodeRateLimited, "slow down %d", 3)
	if e.Code != CodeRateLimited {
		t.Fatalf("code = %v", e.Code)
	}
	if e.Message != "slow down 3" {
		t.Fatalf("message = %q", e.Message)
	}
	if !e.Retryable {
		t.Fatal("rate_limited should default to retryable")
	}
	if e.Error() != "rate_limited: slow down 3" {
		t.Fatalf("Error() = %q", e.Error())
	}
	if e.Unwrap() != nil {
		t.Fatal("Unwrap should be nil without cause")
	}
}

func TestErrorfNonRetryable(t *testing.T) {
	e := Errorf(CodeInvalidInput, "bad")
	if e.Retryable {
		t.Fatal("invalid_input should not be retryable")
	}
}

func TestCodeOf(t *testing.T) {
	se := &Error{Code: CodeContextOverflow, Message: "x"}
	tests := []struct {
		name string
		err  error
		want Code
	}{
		{"direct", se, CodeContextOverflow},
		{"wrapped", fmt.Errorf("outer: %w", se), CodeContextOverflow},
		{"plain", errors.New("boom"), CodeInternal},
		{"canceled", context.Canceled, CodeCancelled},
		{"deadline", context.DeadlineExceeded, CodeCancelled},
		{"nil", nil, ""},
	}
	for _, tt := range tests {
		if got := CodeOf(tt.err); got != tt.want {
			t.Errorf("%s: CodeOf = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"retryable", &Error{Code: CodeProviderUnavailable, Retryable: true}, true},
		{"wrapped", fmt.Errorf("x: %w", &Error{Code: CodeRateLimited, Retryable: true}), true},
		{"non-retryable", &Error{Code: CodePolicyDenied}, false},
		{"plain", errors.New("x"), false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		if got := IsRetryable(tt.err); got != tt.want {
			t.Errorf("%s: IsRetryable = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestErrorUnwrapCause(t *testing.T) {
	cause := errors.New("net down")
	e := Wrap(cause, CodeProviderUnavailable, "call failed")
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should find cause")
	}
	if e.Error() != "provider_unavailable: call failed: net down" {
		t.Fatalf("Error() = %q", e.Error())
	}
}

func TestErrorsIsMatchesCodes(t *testing.T) {
	err := fmt.Errorf("call: %w", Errorf(CodeRateLimited, "slow down"))
	if !errors.Is(err, CodeRateLimited) {
		t.Fatal("errors.Is(err, CodeRateLimited) = false")
	}
	if errors.Is(err, CodeNotFound) {
		t.Fatal("matched another code")
	}
	// the cause stays reachable
	cause := errors.New("boom")
	if w := Wrap(cause, CodeInternal, "x"); !errors.Is(w, cause) || !errors.Is(w, CodeInternal) {
		t.Fatal("Wrap lost its cause or code")
	}
	if errors.Is(errors.New("plain"), CodeInternal) {
		t.Fatal("a plain error has no code")
	}
	if fmt.Sprint(CodeNotFound) != "not_found" {
		t.Fatalf("Code prints as %q", fmt.Sprint(CodeNotFound))
	}
}
