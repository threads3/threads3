package schema

import (
	"context"
	"errors"
	"fmt"
)

// Code classifies a failure for retry, surfacing and recovery decisions.
type Code string

const (
	CodeCapabilityMissing   Code = "capability_missing"
	CodePolicyDenied        Code = "policy_denied"
	CodeApprovalRequired    Code = "approval_required"
	CodeRateLimited         Code = "rate_limited"
	CodeProviderUnavailable Code = "provider_unavailable"
	CodeInvalidOutput       Code = "invalid_output"
	CodeInvalidInput        Code = "invalid_input"
	CodeOutputInvalid       Code = "output_invalid"
	CodeEffectUnknown       Code = "effect_unknown"
	CodeVersionIncompatible Code = "version_incompatible"
	CodeBudgetExhausted     Code = "budget_exhausted"
	CodeStateConflict       Code = "state_conflict"
	CodeNotFound            Code = "not_found"
	CodeContextOverflow     Code = "context_overflow"
	CodeCancelled           Code = "cancelled"
	CodeInternal            Code = "internal"
	CodeUnauthorized        Code = "unauthorized"
	// CodeModelRefused: every candidate model refused (stop_reason refusal)
	// and the definition asks refusals to fail the run (OnRefusal "fail").
	CodeModelRefused Code = "model_refused"
	// CodeTaskBusy is returned when a task already has an active run.
	CodeTaskBusy Code = "task_busy"
	// CodeTransactionConflict is returned when a transaction keeps
	// failing with serialization/deadlock errors after retrying.
	CodeTransactionConflict Code = "transaction_conflict"
)

// Error makes a Code an errors.Is target: errors.Is(err,
// schema.CodeRateLimited) reports whether err's chain holds an *Error
// with that code.
func (c Code) Error() string { return string(c) }

// Error is threads3's canonical error type. Retryable marks failures the caller
// may retry; EffectKnown is false when the error was raised before it could
// be determined whether a side effect happened.
type Error struct {
	Code        Code           `json:"code"`
	Message     string         `json:"message"`
	Retryable   bool           `json:"retryable,omitempty"`
	EffectKnown bool           `json:"effect_known"`
	Details     map[string]any `json:"details,omitempty"`
	Cause       error          `json:"-"`
}

// Error returns "code: message".
func (e *Error) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap returns the underlying cause, if any.
func (e *Error) Unwrap() error { return e.Cause }

// Is matches a Code target: errors.Is(err, schema.CodeNotFound).
func (e *Error) Is(target error) bool {
	c, ok := target.(Code)
	return ok && e.Code == c
}

// Errorf formats a new Error. Retryable defaults from the code
// (rate_limited and provider_unavailable are retryable); EffectKnown
// defaults to true.
func Errorf(code Code, format string, args ...any) *Error {
	return &Error{
		Code:        code,
		Message:     fmt.Sprintf(format, args...),
		Retryable:   defaultRetryable(code),
		EffectKnown: true,
	}
}

// Wrap attaches a cause to an Error built by Errorf.
func Wrap(err error, code Code, format string, args ...any) *Error {
	e := Errorf(code, format, args...)
	e.Cause = err
	return e
}

func defaultRetryable(code Code) bool {
	switch code {
	case CodeRateLimited, CodeProviderUnavailable:
		return true
	default:
		return false
	}
}

// CodeOf extracts the Code of the first *Error in err's chain, mapping
// context cancellation to cancelled and everything else to internal.
func CodeOf(err error) Code {
	var se *Error
	if errors.As(err, &se) {
		return se.Code
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return CodeCancelled
	case err == nil:
		return ""
	default:
		return CodeInternal
	}
}

// IsRetryable reports whether err's chain contains a retryable *Error.
// Non-schema errors are not retryable.
func IsRetryable(err error) bool {
	var se *Error
	if errors.As(err, &se) {
		return se.Retryable
	}
	return false
}
