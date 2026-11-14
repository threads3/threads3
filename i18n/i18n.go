// Package i18n localizes the framework's human-facing text: validation
// errors, notes the engine writes into a conversation, status lines.
//
// The framework writes English. A message is identified by its English
// format string (gettext style); a Catalog maps formats to translations
// with the same verbs in the same order. Hosts pick the language once
// (SetDefault, e.g. i18n/zh.Catalog) or per request (Error.In).
package i18n

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// Catalog maps English formats to translated formats.
type Catalog map[string]string

var current atomic.Pointer[Catalog]

// SetDefault makes c the process-wide language (nil = English).
func SetDefault(c Catalog) {
	if c == nil {
		current.Store(nil)
		return
	}
	current.Store(&c)
}

// Default is the process-wide catalog (nil = English).
func Default() Catalog {
	if p := current.Load(); p != nil {
		return *p
	}
	return nil
}

// In returns format translated by c (format itself when c has none).
func (c Catalog) In(format string) string {
	if t, ok := c[format]; ok && t != "" {
		return t
	}
	return format
}

// T translates format with the default catalog.
func T(format string) string { return Default().In(format) }

// Sprintf formats a message in the default language.
func Sprintf(format string, a ...any) string { return fmt.Sprintf(T(format), a...) }

// Error is a localizable error: its text renders in the default language
// when read, in another one with In.
type Error struct {
	format string
	args   []any
}

// Errorf is fmt.Errorf with a localizable format (%w wraps as usual).
func Errorf(format string, a ...any) error { return &Error{format: format, args: a} }

func (e *Error) Error() string { return e.In(Default()) }

// In renders the error with catalog c.
func (e *Error) In(c Catalog) string { return fmt.Errorf(c.In(e.format), e.args...).Error() }

// English renders the error untranslated.
func (e *Error) English() string { return e.In(nil) }

// Format is the English format (the message id).
func (e *Error) Format() string { return e.format }

func (e *Error) Unwrap() []error {
	switch u := fmt.Errorf(e.format, e.args...).(type) {
	case interface{ Unwrap() []error }:
		return u.Unwrap()
	case interface{ Unwrap() error }:
		if w := u.Unwrap(); w != nil {
			return []error{w}
		}
	}
	return nil
}

// Localize renders err with catalog c when it (or what it wraps first)
// is an *Error, else err.Error().
func Localize(err error, c Catalog) string {
	var e *Error
	if errors.As(err, &e) && e == err {
		return e.In(c)
	}
	return err.Error()
}
